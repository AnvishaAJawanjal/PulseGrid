"""Run only against pulsegridqa. Synthetic records remain in the QA volume."""
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

import httpx
from confluent_kafka.admin import AdminClient
from dotenv import dotenv_values
from streamlit.testing.v1 import AppTest

from pulsegrid import broker, processor, reader
from pulsegrid.demo import drive
from pulsegrid.storage import Counts, connect, store


def docker(*args: str) -> str:
    return subprocess.check_output(
        ["wsl.exe", "-d", "Ubuntu", "--", "docker", *args], text=True, timeout=30
    ).strip()


def check_isolation() -> None:
    for service, port, expected in (("postgres", "5432", "127.0.0.1:55432"),
                                    ("kafka", "9092", "127.0.0.1:9092")):
        actual = docker("compose", "-p", "pulsegridqa", "port", service, port)
        if actual != expected:
            raise SystemExit("Start the isolated pulsegridqa project first.")


def crash_writer(topic: str) -> None:
    broker.TOPIC = topic

    def interrupt(*args):
        store(*args)
        os._exit(73)  # Deliberate process death between durable write and Kafka ack.

    processor.store = interrupt
    with connect() as db:
        processor.drain(db, topic)


def exercise(topic: str, client: httpx.Client) -> None:
    seed = int(topic.split(".")[-1], 16)
    print("QA seed", seed, flush=True)
    events = drive(datetime(2027, 1, 1, tzinfo=timezone.utc), 60, seed)
    broker.publish(events[:10], False)
    crash = subprocess.run([sys.executable, "-m", "qa.run", topic], timeout=45)
    assert crash.returncode == 73
    with connect() as db:
        assert processor.drain(db, topic) == Counts(duplicates=10)
        print("Crash recovery: 10 redeliveries, zero inserts", flush=True)
        start = monotonic()
        for i in range(30):
            sleep(max(0, start + i*2 - monotonic()))
            broker.publish(events[i*20:(i+1)*20], False)
            counts = processor.drain(db, topic)
            assert counts == (Counts(10, 10) if i == 0 else Counts(20))
            response = client.get("/fleet/window").raise_for_status()
            assert len(response.json()) >= 10
            if i in (4, 14, 24):
                print(docker("stats", "--no-stream", "pulsegridqa-kafka-1",
                             "pulsegridqa-postgres-1"), flush=True)
        sleep(max(0, start + 60 - monotonic()))
        print(f"600 deliveries in {monotonic()-start:.2f}s, 30 successful API reads")
        broker.publish(events, False)
        assert processor.drain(db, topic) == Counts(duplicates=600)
    ids = [e.event_id for e in events]
    with reader.connect() as db:
        assert db.execute("SELECT count(*) AS n FROM telemetry WHERE event_id=ANY(%s::uuid[])",
                          (ids,)).fetchone()["n"] == 600
        totals = db.execute("""
            SELECT count(*) AS n, count(DISTINCT (event_id,kind)) AS distinct_n
            FROM anomalies WHERE event_id=ANY(%s::uuid[])
        """, (ids,)).fetchone()
        assert totals["n"] == totals["distinct_n"] > 0
        print("Unique rows: 600, unique alerts:", totals["n"])
    assert client.get("/anomalies").raise_for_status().json()
    assert client.get("/fleet/summary").raise_for_status().json()["located"] == 10
    view = AppTest.from_file(str(Path("dashboard.py").resolve()), default_timeout=30).run()
    assert not view.exception and view.metric[0].value == "10"
    assert view.get("imgs") or view.get("image")
    assert any("above" in c.value or "Unusual" in c.value for c in view.caption)
    print("Live HTTP to Streamlit AppTest: 10 vehicles and map")


def main() -> None:
    check_isolation()
    if len(sys.argv) == 2 and sys.argv[1].startswith("pulsegrid.qa."):
        crash_writer(sys.argv[1])
        return
    topic = broker.TOPIC = "pulsegrid.qa." + uuid4().hex
    broker.ensure_topic()
    os.environ["PULSEGRID_API_PORT"] = "18004"
    server = subprocess.Popen([sys.executable, "-m", "pulsegrid.api"])
    try:
        with httpx.Client(base_url="http://127.0.0.1:18004", trust_env=False, timeout=8) as client:
            for _ in range(50):
                if server.poll() is not None:
                    raise RuntimeError("Local API could not start")
                try:
                    client.get("/ready").raise_for_status()
                    break
                except httpx.ConnectError:
                    sleep(0.25)
            else:
                raise TimeoutError("Local API not ready")
            for path in ("/openapi.json", "/docs", "/ready", "/vehicles", "/anomalies"):
                body = client.get(path).raise_for_status().text
                for key, value in dotenv_values(".env").items():
                    if key.endswith("_PASSWORD") and value and value in body:
                        raise RuntimeError("Credential in API response")
            exercise(topic, client)
    finally:
        server.terminate()
        server.wait(timeout=10)
        admin = AdminClient(broker.LOCAL)
        admin.delete_topics([topic], request_timeout=15)[topic].result()


if __name__ == "__main__":
    main()
