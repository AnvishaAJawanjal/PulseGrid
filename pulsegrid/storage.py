"""Atomic telemetry and rejection batches for the local writer."""
from dataclasses import dataclass

import psycopg
from confluent_kafka import Message
from dotenv import dotenv_values

from .schema import Event, decode
from .detection import detect


def connect() -> psycopg.Connection:
    password = dotenv_values(".env").get("WRITER_PASSWORD")
    if not password:
        raise RuntimeError("missing WRITER_PASSWORD in .env")
    return psycopg.connect(host="127.0.0.1", port=55432, dbname="pulsegrid",
                           user="pulsegrid_writer", password=password,
                           connect_timeout=5, autocommit=True,
                           options="-c statement_timeout=10000 -c timezone=UTC")


@dataclass
class Counts:
    inserted: int = 0
    duplicates: int = 0
    rejected: int = 0


INSERT = """
INSERT INTO telemetry (
    event_id, schema_version, vehicle_id, source, event_time, sequence,
    latitude, longitude, speed_kph, heading_deg, odometer_km,
    fuel_pct, engine_temp_c, battery_voltage_v, ignition_on
) VALUES (
    %(event_id)s, %(schema_version)s, %(vehicle_id)s, %(source)s, %(event_time)s,
    %(sequence)s, %(latitude)s, %(longitude)s, %(speed_kph)s, %(heading_deg)s,
    %(odometer_km)s, %(fuel_pct)s, %(engine_temp_c)s, %(battery_voltage_v)s,
    %(ignition_on)s
) ON CONFLICT (event_id) DO NOTHING
"""


def parameters(event: Event) -> dict[str, object]:
    row = event.model_dump(exclude={"location"})
    row["latitude"] = event.location.latitude if event.location else None
    row["longitude"] = event.location.longitude if event.location else None
    return row


def store(db: psycopg.Connection, messages: list[Message]) -> Counts:
    # A nested transaction would release a savepoint before the outer commit.
    if not db.autocommit or db.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
        raise RuntimeError("writer requires an idle autocommit connection")
    valid, rejected = [], []
    for msg in messages:
        try:
            event = decode(msg.key(), msg.value())
        except ValueError as exc:
            rejected.append((msg.topic(), msg.partition(), msg.offset(), str(exc)[:256]))
        else:
            valid.append(event)

    inserted = 0
    with db.transaction(), db.cursor() as cursor:
        if valid:
            cursor.executemany(INSERT + " RETURNING event_id",
                               [parameters(e) for e in valid], returning=True)
            alerts = []
            for index, event in enumerate(valid):
                if index:
                    cursor.nextset()
                if cursor.fetchone() is None:
                    continue
                inserted += 1
                for hit in detect(event):
                    alerts.append((event.event_id, event.vehicle_id, event.event_time, *hit))
            if alerts:
                cursor.executemany("""
                    INSERT INTO anomalies (event_id, vehicle_id, event_time, kind, severity, reason)
                    VALUES (%s, %s, %s, %s, %s, %s)
                """, alerts)
        if rejected:
            cursor.executemany("""
                INSERT INTO rejected_events (topic, partition_id, record_offset, reason)
                VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING
            """, rejected)
    return Counts(inserted, len(valid) - inserted, len(rejected))
