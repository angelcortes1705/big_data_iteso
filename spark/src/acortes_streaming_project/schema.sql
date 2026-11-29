-- Ángel Alí Cortés González (750806)

DROP TABLE IF EXISTS lot_window_stats;
DROP TABLE IF EXISTS parking_events;
DROP TABLE IF EXISTS parking_lots;

CREATE TABLE parking_lots (
    lot_id      VARCHAR(10)  PRIMARY KEY,
    lot_name    VARCHAR(80)  NOT NULL,
    capacity    INTEGER      NOT NULL CHECK (capacity > 0),
    updated_at  TIMESTAMP    NOT NULL DEFAULT now()
);

CREATE TABLE parking_events (
    event_id        UUID          PRIMARY KEY,
    event_time      TIMESTAMP     NOT NULL,
    event_type      VARCHAR(5)    NOT NULL CHECK (event_type IN ('ENTRY', 'EXIT')),
    lot_id          VARCHAR(10)   NOT NULL REFERENCES parking_lots(lot_id),
    plate           VARCHAR(10)   NOT NULL,
    vehicle_type    VARCHAR(12)   NOT NULL CHECK (vehicle_type IN ('car', 'suv', 'motorcycle', 'van', 'electric')),
    entry_time      TIMESTAMP     NOT NULL,
    duration_min    INTEGER       CHECK (duration_min >= 0),
    fee_mxn         NUMERIC(8, 2) CHECK (fee_mxn >= 0),
    payment_method  VARCHAR(5)    CHECK (payment_method IN ('card', 'cash', 'app')),
    occupied_spots  INTEGER       NOT NULL CHECK (occupied_spots >= 0),
    occupancy_pct   NUMERIC(5, 2) NOT NULL CHECK (occupancy_pct BETWEEN 0 AND 100),
    inserted_at     TIMESTAMP     NOT NULL DEFAULT now(),
    CHECK ((event_type = 'EXIT') = (duration_min IS NOT NULL))
);

CREATE TABLE lot_window_stats (
    lot_id             VARCHAR(10)    NOT NULL REFERENCES parking_lots(lot_id),
    window_start       TIMESTAMP      NOT NULL,
    window_end         TIMESTAMP      NOT NULL,
    events             INTEGER        NOT NULL CHECK (events >= 0),
    entries            INTEGER        NOT NULL CHECK (entries >= 0),
    exits              INTEGER        NOT NULL CHECK (exits >= 0),
    revenue_mxn        NUMERIC(10, 2) NOT NULL CHECK (revenue_mxn >= 0),
    avg_duration_min   NUMERIC(8, 2),
    max_occupancy_pct  NUMERIC(5, 2)  NOT NULL,
    updated_at         TIMESTAMP      NOT NULL DEFAULT now(),
    PRIMARY KEY (lot_id, window_start),
    CHECK (window_end > window_start)
);

CREATE INDEX idx_parking_events_lot_time ON parking_events (lot_id, event_time);