"""Bounded PostgreSQL reads for the local API."""
import os
from datetime import datetime
from typing import Any

import psycopg
from dotenv import dotenv_values
from psycopg.rows import dict_row

from .schema import FLEET

Row = dict[str, Any]


def connect() -> psycopg.Connection[Row]:
    password = os.getenv("READER_PASSWORD") or dotenv_values(".env").get("READER_PASSWORD")
    if not password:
        raise psycopg.OperationalError("Reader not configured")
    return psycopg.connect(
        host="127.0.0.1", port=55432, dbname="pulsegrid", user="pulsegrid_reader",
        password=password, connect_timeout=3, row_factory=dict_row,
        options="-c default_transaction_read_only=on -c statement_timeout=3000 -c timezone=UTC",
    )


def latest(vehicles: tuple[str, ...] = FLEET) -> list[Row]:
    with connect() as db:
        return db.execute("""
            SELECT t.* FROM unnest(%s::text[]) AS fleet(id)
            CROSS JOIN LATERAL (
                SELECT * FROM public.telemetry WHERE vehicle_id = fleet.id
                ORDER BY event_time DESC, event_id DESC LIMIT 1
            ) t ORDER BY t.vehicle_id LIMIT 10
        """, (list(vehicles),)).fetchall()


def history(vehicle: str, start: datetime, end: datetime,
            limit: int, offset: int) -> list[Row]:
    with connect() as db:
        return db.execute("""
            SELECT * FROM public.telemetry
            WHERE vehicle_id = %s AND event_time >= %s AND event_time < %s
            ORDER BY event_time DESC, event_id DESC LIMIT %s OFFSET %s
        """, (vehicle, start, end, limit + 1, offset)).fetchall()
