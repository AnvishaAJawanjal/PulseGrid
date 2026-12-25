\getenv writer_password WRITER_PASSWORD
BEGIN;
CREATE ROLE pulsegrid_writer LOGIN PASSWORD :'writer_password';
REVOKE CREATE ON SCHEMA public FROM PUBLIC;

CREATE TABLE telemetry (
    event_id uuid PRIMARY KEY,
    schema_version integer NOT NULL CHECK (schema_version = 1),
    vehicle_id varchar(8) NOT NULL CHECK (vehicle_id ~ '^veh-00(0[1-9]|10)$'),
    source varchar(64) NOT NULL,
    event_time timestamptz NOT NULL,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    sequence bigint NOT NULL CHECK (sequence >= 0),
    latitude double precision CHECK (latitude BETWEEN -90 AND 90),
    longitude double precision CHECK (longitude BETWEEN -180 AND 180),
    CHECK ((latitude IS NULL) = (longitude IS NULL)),
    speed_kph double precision NOT NULL CHECK (speed_kph BETWEEN 0 AND 300),
    heading_deg double precision CHECK (heading_deg >= 0 AND heading_deg < 360),
    odometer_km double precision NOT NULL CHECK (odometer_km BETWEEN 0 AND 1000000000),
    fuel_pct double precision CHECK (fuel_pct BETWEEN 0 AND 100),
    engine_temp_c double precision CHECK (engine_temp_c BETWEEN -40 AND 250),
    battery_voltage_v double precision CHECK (battery_voltage_v BETWEEN 0 AND 100),
    ignition_on boolean NOT NULL
);
CREATE INDEX telemetry_latest ON telemetry (vehicle_id, event_time DESC);

CREATE TABLE rejected_events (
    topic text NOT NULL,
    partition_id integer NOT NULL,
    record_offset bigint NOT NULL,
    reason varchar(256) NOT NULL,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (topic, partition_id, record_offset)
);
GRANT INSERT ON telemetry, rejected_events TO pulsegrid_writer;
GRANT SELECT (event_id) ON telemetry TO pulsegrid_writer;
COMMIT;
