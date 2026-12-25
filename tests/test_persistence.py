import os
from datetime import datetime
from uuid import uuid4

import psycopg
import pytest
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient
from dotenv import dotenv_values
from psycopg.rows import dict_row

from pulsegrid import broker
from pulsegrid.processor import drain
from pulsegrid.simulator import simulate
from pulsegrid.storage import Counts


@pytest.mark.skipif(os.getenv("PULSEGRID_INTEGRATION") != "1", reason="needs local services")
def test_durable_replay_and_rollback(monkeypatch: pytest.MonkeyPatch) -> None:
    topic = f"pulsegrid.storage.{uuid4().hex}"
    monkeypatch.setattr(broker, "TOPIC", topic)
    admin = AdminClient(broker.LOCAL)
    try:
        broker.ensure_topic()
        with psycopg.connect(host="127.0.0.1", port=55432, dbname="pulsegrid",
                             user="postgres", password=dotenv_values(".env")["POSTGRES_PASSWORD"],
                             connect_timeout=5, autocommit=True) as db:
            # Session-local copies keep repeat tests independent of the operator's rows.
            for sql in (
                "CREATE TEMP TABLE telemetry (LIKE public.telemetry INCLUDING ALL)",
                "CREATE TEMP TABLE anomalies (LIKE public.anomalies INCLUDING ALL)",
                "GRANT INSERT ON anomalies TO pulsegrid_writer",
                "CREATE TEMP TABLE rejected_events (LIKE public.rejected_events INCLUDING ALL)",
                "GRANT INSERT ON telemetry, rejected_events TO pulsegrid_writer",
                "GRANT SELECT (event_id) ON telemetry TO pulsegrid_writer",
            ):
                db.execute(sql)
            events = simulate()
            broker.publish(events, False)
            db.execute("SET ROLE pulsegrid_writer")
            assert drain(db, topic) == Counts(inserted=1000)
            assert drain(db, topic) == Counts()
            # A new group re-reads identical Kafka offsets after database commit.
            assert drain(db, topic + ".replay") == Counts(duplicates=1000)
            broker.publish(events, False)
            assert drain(db, topic) == Counts(duplicates=1000)
            db.execute("RESET ROLE")
            expected = {e.event_id: e.model_dump() for e in events}
            with db.cursor(row_factory=dict_row) as cursor:
                cursor.execute("SELECT * FROM telemetry")
                for row in cursor:
                    assert isinstance(row.pop("received_at"), datetime)
                    row["event_time"] = row["event_time"].isoformat()
                    row["event_id"] = str(row["event_id"])
                    assert row.pop("latitude") is None
                    assert row.pop("longitude") is None
                    row["location"] = None
                    assert row == expected.pop(row["event_id"])
            assert not expected

            db.execute("ALTER TABLE rejected_events ADD CONSTRAINT fail CHECK (false)")
            producer = Producer(broker.LOCAL)
            event = simulate(43, ticks=1)[0].model_copy(update={"engine_temp_c": 125.0})
            producer.produce(topic, key=event.vehicle_id, value=event.model_dump_json(), partition=0)
            producer.produce(topic, key="veh-0001", value=b'{"private":"do-not-store"}', partition=0)
            assert producer.flush(10) == 0
            db.execute("SET ROLE pulsegrid_writer")
            with pytest.raises(psycopg.errors.CheckViolation):
                drain(db, topic)
            db.execute("RESET ROLE")
            assert db.execute("SELECT count(*) FROM telemetry").fetchone() == (1000,)
            assert not db.execute("SELECT kind FROM anomalies WHERE event_id=%s",
                                  (event.event_id,)).fetchall()
            db.execute("ALTER TABLE rejected_events DROP CONSTRAINT fail")
            db.execute("SET ROLE pulsegrid_writer")
            assert drain(db, topic) == Counts(inserted=1, rejected=1)
            broker.publish([event], False)
            assert drain(db, topic) == Counts(duplicates=1)
            assert drain(db, topic) == Counts()
            db.execute("RESET ROLE")
            rows = db.execute("SELECT reason FROM rejected_events").fetchall()
            assert db.execute("SELECT kind FROM anomalies WHERE event_id=%s ORDER BY kind",
                              (event.event_id,)).fetchall() == [("gaussian_v1",), ("heat",)]
            assert len(rows) == 1 and "do-not-store" not in rows[0][0]
    finally:
        admin.delete_topics([topic], request_timeout=15)[topic].result()
