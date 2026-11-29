"""
Ángel Alí Cortés González (750806)

Simulates the gates of six mall parking lots in Guadalajara. Every time a car
enters or leaves a lot, one JSON event is sent to Kafka.
"""

import argparse
import json
import math
import random
import string
import time
import uuid
from datetime import datetime, timedelta
from kafka import KafkaProducer

# lot_id: (mall name, capacity, hourly rate $)
GDL_PARKING_LOTS = {
    "LOT-01": ("Galerias", 120, 25.0),
    "LOT-02": ("Andares", 300, 35.0),
    "LOT-03": ("Gran Plaza", 450, 30.0),
    "LOT-04": ("Forum", 600, 45.0),
    "LOT-05": ("La Perla", 150, 20.0),
    "LOT-06": ("Punto Sur", 250, 15.0),
}

# More cars than any other vehicle type
VEHICLE_TYPES = ["car", "suv", "motorcycle", "van", "electric"]
VEHICLE_WEIGHTS = [55, 25, 10, 5, 5]
# Price multiplier: motorcycles pay half, vans pay 50 % more
VEHICLE_PRICE_FACTOR = {"car": 1.0, "suv": 1.0, "motorcycle": 0.5, "van": 1.5, "electric": 1.0}
PAYMENT_METHODS = ["card", "cash", "app"]
PAYMENT_WEIGHTS = [50, 20, 30]
FREE_MINUTES = 15          
MIN_MINUTES_PARKED = 10        # a car must stay at least this long before it can leave
START_OCCUPANCY = (0.30, 0.70)  # each lot starts between 30 % and 70 % full
TIME_FORMAT = "%Y-%m-%d %H:%M:%S"

def random_plate() -> str: #Mexican style
    letters = string.ascii_uppercase
    return (f"{''.join(random.choices(letters, k=3))}-"
            f"{random.randint(100, 999)}-{random.choice(letters)}")

def random_vehicle_type() -> str:
    return random.choices(VEHICLE_TYPES, weights=VEHICLE_WEIGHTS)[0]

def parking_fee(minutes_parked: int, hourly_rate: float, vehicle_type: str) -> float: #First 15 free
    if minutes_parked <= FREE_MINUTES:
        return 0.0
    hours = math.ceil(minutes_parked / 60)
    return round(hours * hourly_rate * VEHICLE_PRICE_FACTOR[vehicle_type], 2)

class GateSimulator: #Remembers cars inside. Every exit matches an entry
    def __init__(self):
        now = datetime.now()
        self.cars_inside = {}
        for lot_id, (_, capacity, _) in GDL_PARKING_LOTS.items():
            n_cars = int(capacity * random.uniform(*START_OCCUPANCY))
            self.cars_inside[lot_id] = {
                random_plate(): (now - timedelta(minutes=random.randint(10, 300)), random_vehicle_type())
                for _ in range(n_cars)
            }

    def next_gate_event(self) -> dict:
        lot_id = random.choice(list(GDL_PARKING_LOTS))
        mall, capacity, hourly_rate = GDL_PARKING_LOTS[lot_id]
        inside = self.cars_inside[lot_id]
        now = datetime.now().replace(microsecond=0)

        ready_to_leave = [plate for plate, (entered, _) in inside.items()
                          if (now - entered).total_seconds() >= MIN_MINUTES_PARKED * 60]

        # A full lot can only have exits. The fuller it is the more likely an exit
        if len(inside) >= capacity:
            is_entry = False
            if not ready_to_leave:
                # nobody has stayed long enough yet, so the car that entered first leaves
                ready_to_leave = [min(inside, key=lambda plate: inside[plate][0])]
        elif not ready_to_leave:
            is_entry = True
        else:
            is_entry = random.random() > len(inside) / capacity

        event = {
            "event_id": str(uuid.uuid4()),
            "event_time": now.strftime(TIME_FORMAT),
            "lot_id": lot_id,
            "lot_name": mall,
            "capacity": capacity,
        }

        if is_entry:
            plate, vehicle_type = random_plate(), random_vehicle_type()
            inside[plate] = (now, vehicle_type)
            event.update({
                "event_type": "ENTRY",
                "plate": plate,
                "vehicle_type": vehicle_type,
                "entry_time": now.strftime(TIME_FORMAT),
                "duration_min": None,
                "fee_mxn": None,
                "payment_method": None,
            })
        else:
            plate = random.choice(ready_to_leave)
            entered, vehicle_type = inside.pop(plate)
            minutes_parked = int((now - entered).total_seconds() // 60)
            fee = parking_fee(minutes_parked, hourly_rate, vehicle_type)
            event.update({
                "event_type": "EXIT",
                "plate": plate,
                "vehicle_type": vehicle_type,
                "entry_time": entered.strftime(TIME_FORMAT),
                "duration_min": minutes_parked,
                "fee_mxn": fee,
                "payment_method": None if fee == 0 else random.choices(PAYMENT_METHODS, weights=PAYMENT_WEIGHTS)[0],
            })

        event["occupied_spots"] = len(inside)
        return event

def run_producer(args):
    # Key is lot_id, so all the events of one lot land in the same partition in order
    producer = KafkaProducer(
        bootstrap_servers=args.broker,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda event: json.dumps(event).encode("utf-8"),
    )
    gates = GateSimulator()

    print(f"Connected to broker : {args.broker}")
    print(f"Topic               : {args.topic}")
    print(f"Records to send     : {'unlimited' if args.records == 0 else args.records}")
    print(f"Rate                : ~{args.rate} messages per second")
    print("-" * 55)

    sent = 0
    try:
        while args.records == 0 or sent < args.records:
            event = gates.next_gate_event()
            producer.send(args.topic, key=event["lot_id"], value=event)

            sent += 1
            print(f"[{sent}] {event['event_time']} {event['event_type']:<5} {event['lot_id']} "
                  f"{event['plate']} ({event['vehicle_type']}) "
                  f"occupied={event['occupied_spots']}/{event['capacity']}"
                  + (f" fee={event['fee_mxn']}" if event["event_type"] == "EXIT" else ""))

            # random pause so the messages do not arrive at a perfectly fixed pace
            time.sleep(random.uniform(0.5, 1.5) / args.rate)

    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        producer.flush()
        producer.close()
        print(f"\nDone. Total records sent: {sent}")

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Send smart-parking gate events to a Kafka topic")
    parser.add_argument("--rate", type=float, default=1.0, help="Average messages per second")
    return parser

def main():
    args = build_parser().parse_args()
    run_producer(args)

if __name__ == "__main__":
    main()
