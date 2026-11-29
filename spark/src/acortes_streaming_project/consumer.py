"""
Ángel Alí Cortés González (750806)
Reads the parking-events Kafka topic, cleans the gate events and runs two
streaming queries that write to PostgreSQL 

The database credentials come from .env:
  PG_HOST, PG_PORT, PG_DB, PG_USER, PG_PASSWORD
"""
import argparse
import os
import shutil
from pathlib import Path
import findspark
findspark.init()
import pyspark.sql.functions as F
from pyspark.sql.types import (StructType, StructField, StringType, IntegerType, DoubleType)
from pcamarillor.spark_utils import SparkUtils

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3"
POSTGRES_JAR = "/opt/spark/work-dir/notebooks/jars/postgresql-42.7.13.jar"
CHECKPOINT_DIR = "/opt/spark/work-dir/checkpoints/parking"

WINDOW = "2 minutes" # short windows so the results change during the demo
WATERMARK = "1 minute" # events more than 1 minute late are ignored
TRIGGER = "10 seconds" # one microbatch every 10 seconds

# Same fields that producer.py sends
PARKING_EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_time", StringType()),
    StructField("lot_id", StringType()),
    StructField("lot_name", StringType()),
    StructField("capacity", IntegerType()),
    StructField("event_type", StringType()),
    StructField("plate", StringType()),
    StructField("vehicle_type", StringType()),
    StructField("entry_time", StringType()),
    StructField("duration_min", IntegerType()),
    StructField("fee_mxn", DoubleType()),
    StructField("payment_method", StringType()),
    StructField("occupied_spots", IntegerType()),
])

class ParkingDbWriter: # Writes each microbatch to a staging table with JDBC then upserts it with SQL

    def __init__(self, spark):
        missing = [v for v in ("PG_HOST", "PG_DB", "PG_USER", "PG_PASSWORD") if not os.environ.get(v)]
        if missing:
            raise SystemExit(f"Missing environment variables: {', '.join(missing)} (see .env.example)")
        self.spark = spark
        self.url = (f"jdbc:postgresql://{os.environ['PG_HOST']}:{os.environ.get('PG_PORT', '5432')}"
                    f"/{os.environ['PG_DB']}")
        self.user = os.environ["PG_USER"]
        self.password = os.environ["PG_PASSWORD"]

    def write_staging(self, df, table): # Spark JDBC writer cannot upsert so the batch first goes to a staging table
        (df.write
            .format("jdbc")
            .option("url", self.url)
            .option("dbtable", table)
            .option("user", self.user)
            .option("password", self.password)
            .option("driver", "org.postgresql.Driver")
            .mode("overwrite") # the staging table only keeps the current micro-batch
            .save())

    def run_sql(self, *statements): # Runs the upserts in a single transaction with the PostgreSQL JDBC driver
        jvm = self.spark._jvm
        props = jvm.java.util.Properties()
        props.setProperty("user", self.user)
        props.setProperty("password", self.password)
        conn = jvm.org.postgresql.Driver().connect(self.url, props)
        try:
            conn.setAutoCommit(False)
            stmt = conn.createStatement()
            for sql in statements:
                stmt.executeUpdate(sql)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

UPSERT_LOTS = """
    INSERT INTO parking_lots (lot_id, lot_name, capacity, updated_at)
    SELECT DISTINCT ON (lot_id) lot_id, lot_name, capacity, now()
    FROM {staging}
    ORDER BY lot_id
    ON CONFLICT (lot_id) DO UPDATE
    SET lot_name = EXCLUDED.lot_name,
        capacity = EXCLUDED.capacity,
        updated_at = now()
"""

# if a batch is processed again after a restart, an event is not saved twice
INSERT_EVENTS = """
    INSERT INTO parking_events (event_id, event_time, event_type, lot_id, plate, vehicle_type,
                                entry_time, duration_min, fee_mxn, payment_method,
                                occupied_spots, occupancy_pct)
    SELECT event_id::uuid, event_time, event_type, lot_id, plate, vehicle_type,
           entry_time, duration_min, fee_mxn, payment_method, occupied_spots, occupancy_pct
    FROM stg_parking_events
    ON CONFLICT (event_id) DO NOTHING
"""

# an open window arrives again with new totals in every batch
UPSERT_WINDOWS = """
    INSERT INTO lot_window_stats (lot_id, window_start, window_end, events, entries, exits,
                                  revenue_mxn, avg_duration_min, max_occupancy_pct, updated_at)
    SELECT lot_id, window_start, window_end, events, entries, exits,
           revenue_mxn, avg_duration_min, max_occupancy_pct, now()
    FROM stg_lot_window_stats
    ON CONFLICT (lot_id, window_start) DO UPDATE
    SET events            = EXCLUDED.events,
        entries           = EXCLUDED.entries,
        exits             = EXCLUDED.exits,
        revenue_mxn       = EXCLUDED.revenue_mxn,
        avg_duration_min  = EXCLUDED.avg_duration_min,
        max_occupancy_pct = EXCLUDED.max_occupancy_pct,
        updated_at        = now()
"""

# Transformations
def read_kafka(spark, broker, topic, starting_offsets):
    return (spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", broker)
            .option("subscribe", topic)
            .option("startingOffsets", starting_offsets)
            .load())

def parse_gate_events(kafka_df): #Kafka -> JSON -> column
    return (kafka_df
            .select(F.from_json(F.col("value").cast("string"), PARKING_EVENT_SCHEMA).alias("e"))
            .select("e.*")
            .withColumn("event_time", F.to_timestamp("event_time", "yyyy-MM-dd HH:mm:ss"))
            .withColumn("entry_time", F.to_timestamp("entry_time", "yyyy-MM-dd HH:mm:ss")))

def clean_gate_events(df): # Drops events that could not be parsed or make no sense and adds the occupancy %
    return (df
            .filter(F.col("event_id").isNotNull() & F.col("event_time").isNotNull()
                    & F.col("lot_id").isNotNull() & F.col("event_type").isin("ENTRY", "EXIT")
                    & (F.col("capacity") > 0)
                    & F.col("occupied_spots").between(0, F.col("capacity")))
            .withColumn("occupancy_pct", F.round(F.col("occupied_spots") / F.col("capacity") * 100, 2)))


def lot_window_aggregates(events): #Tumbling windows by event_time for every lot
    return (events
            .withWatermark("event_time", WATERMARK)
            .groupBy(F.window("event_time", WINDOW), "lot_id", "lot_name", "capacity")
            .agg(F.count("*").alias("events"),
                 F.sum(F.when(F.col("event_type") == "ENTRY", 1).otherwise(0)).alias("entries"),
                 F.sum(F.when(F.col("event_type") == "EXIT", 1).otherwise(0)).alias("exits"),
                 F.round(F.sum(F.coalesce("fee_mxn", F.lit(0.0))), 2).alias("revenue_mxn"),
                 F.round(F.avg("duration_min"), 2).alias("avg_duration_min"),
                 F.max("occupancy_pct").alias("max_occupancy_pct"))
            .select("lot_id", "lot_name", "capacity",
                    F.col("window.start").alias("window_start"),
                    F.col("window.end").alias("window_end"),
                    "events", "entries", "exits", "revenue_mxn", "avg_duration_min", "max_occupancy_pct"))

# foreachBatch functions
def events_batch_writer(db):
    def write_events(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        db.write_staging(batch_df, "stg_parking_events")
        db.run_sql(UPSERT_LOTS.format(staging="stg_parking_events"), INSERT_EVENTS)
        print(f"[events]  batch {batch_id}: {batch_df.count()} events upserted")
    return write_events


def windows_batch_writer(db):
    def write_windows(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        db.write_staging(batch_df, "stg_lot_window_stats")
        db.run_sql(UPSERT_LOTS.format(staging="stg_lot_window_stats"), UPSERT_WINDOWS)
        print(f"[windows] batch {batch_id}: {batch_df.count()} window rows upserted")
    return write_windows

#main
def build_parser():
    p = argparse.ArgumentParser(description="Smart parking streaming consumer (Kafka -> Spark -> PostgreSQL)")
    p.add_argument("--broker", default="kafka:9093")
    p.add_argument("--topic", default="parking-events")
    p.add_argument("--starting-offsets", default="earliest", choices=["earliest", "latest"],
                   help="Where to start when there is no checkpoint (default: earliest)")
    p.add_argument("--reset", action="store_true", help="Delete the checkpoints before starting")
    return p


def main():
    args = build_parser().parse_args()

    if args.reset and Path(CHECKPOINT_DIR).is_dir():
        shutil.rmtree(CHECKPOINT_DIR)

    su = SparkUtils("smart-parking-consumer", "local[*]",
                    spark_jars=POSTGRES_JAR, spark_packages=KAFKA_PACKAGE)
    su.spark.sparkContext.setLogLevel("WARN")
    db = ParkingDbWriter(su.spark)

    events = clean_gate_events(parse_gate_events(
        read_kafka(su.spark, args.broker, args.topic, args.starting_offsets)))

    # Query 1
    events_query = (events
                    .withWatermark("event_time", WATERMARK)
                    .dropDuplicatesWithinWatermark(["event_id"])
                    .writeStream
                    .queryName("parking_events")
                    .outputMode("append")
                    .foreachBatch(events_batch_writer(db))
                    .option("checkpointLocation", f"{CHECKPOINT_DIR}/events")
                    .trigger(processingTime=TRIGGER)
                    .start())

    # Query 2
    windows_query = (lot_window_aggregates(events)
                     .writeStream
                     .queryName("lot_window_stats")
                     .outputMode("update")
                     .foreachBatch(windows_batch_writer(db))
                     .option("checkpointLocation", f"{CHECKPOINT_DIR}/windows")
                     .trigger(processingTime=TRIGGER)
                     .start())

    print(f"Streaming from {args.topic} into {db.url}")
    try:
        su.spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\nStopping queries...")
        events_query.stop()
        windows_query.stop()
    finally:
        su.spark.stop()

if __name__ == "__main__":
    main()