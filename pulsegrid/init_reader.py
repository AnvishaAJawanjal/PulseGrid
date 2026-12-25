"""Provision a local read-only role on existing or fresh PulseGrid volumes."""
from pathlib import Path
from secrets import token_hex

import psycopg
from dotenv import dotenv_values
from psycopg import sql


def provision() -> None:
    settings = dotenv_values(".env")
    if not settings.get("POSTGRES_PASSWORD"):
        raise SystemExit("Initialize .env before provisioning the reader.")
    password = settings.get("READER_PASSWORD")
    if not password:
        password = token_hex(32)
        with Path(".env").open("a", encoding="utf-8") as config:
            config.write(f"\nREADER_PASSWORD={password}\n")

    with psycopg.connect(host="127.0.0.1", port=55432, dbname="pulsegrid",
                          user="postgres", password=settings["POSTGRES_PASSWORD"],
                          connect_timeout=5) as db:
        if not db.execute("SELECT 1 FROM pg_roles WHERE rolname = %s",
                          ("pulsegrid_reader",)).fetchone():
            db.execute(sql.SQL("CREATE ROLE pulsegrid_reader LOGIN PASSWORD {}")
                       .format(sql.Literal(password)))
        db.execute("ALTER ROLE pulsegrid_reader SET default_transaction_read_only = on")
        db.execute("GRANT SELECT ON public.telemetry TO pulsegrid_reader")
        migration = Path(__file__).resolve().parents[1] / "db" / "002_anomalies.sql"
        db.execute(sql.SQL(migration.read_text(encoding="utf-8")))
        db.execute("""
            CREATE INDEX IF NOT EXISTS telemetry_history
            ON public.telemetry (vehicle_id, event_time DESC, event_id DESC)
        """)


if __name__ == "__main__":
    try:
        provision()
    except psycopg.Error:
        raise SystemExit("Reader setup failed. Check PostgreSQL and .env.") from None
    print("Reader provisioned. Check /ready after starting the API.")
