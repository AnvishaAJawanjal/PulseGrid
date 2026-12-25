"""Drain one snapshot with a single local writer per group."""
import sys
from time import monotonic, sleep

import psycopg
from confluent_kafka import (OFFSET_INVALID, Consumer, KafkaException, Message,
                             TopicPartition)

from . import broker
from .storage import Counts, connect, store

GROUP = "pulsegrid-postgres-v1"


def persist_batch(db: psycopg.Connection, consumer: Consumer,
                  messages: list[Message]) -> Counts:
    offsets = {(m.topic(), m.partition()): m.offset() + 1 for m in messages}
    result = store(db, messages)
    # Only acknowledge this committed batch, never a prefetched position.
    committed = consumer.commit(
        offsets=[TopicPartition(t, p, n) for (t, p), n in offsets.items()],
        asynchronous=False,
    )
    for tp in committed:
        if tp.error:
            raise KafkaException(tp.error)
    return result


def drain(db: psycopg.Connection, group: str = GROUP) -> Counts:
    broker.ensure_topic()
    consumer = Consumer({**broker.LOCAL, "group.id": group, "enable.auto.commit": False,
                         "enable.auto.offset.store": False, "auto.offset.reset": "error"})
    try:
        parts = [TopicPartition(broker.TOPIC, i) for i in range(broker.PARTITIONS)]
        starts = consumer.committed(parts, timeout=20)
        ends = {}
        for tp in starts:
            if tp.error:
                raise KafkaException(tp.error)
            low, high = consumer.get_watermark_offsets(tp, timeout=10)
            if tp.offset == OFFSET_INVALID:
                tp.offset = low
            if not low <= tp.offset <= high:
                raise RuntimeError("stored offset outside retained range")
            ends[tp.partition] = high
        consumer.assign(starts)
        positions = {tp.partition: tp.offset for tp in starts}
        totals = Counts()
        deadline = monotonic() + 30
        while positions != ends:
            if monotonic() >= deadline:
                raise TimeoutError("no progress reading Kafka snapshot")
            batch = []
            for msg in consumer.consume(250, timeout=0.5):
                if msg.error():
                    raise KafkaException(msg.error())
                p = msg.partition()
                if msg.offset() >= ends[p]:
                    continue
                if msg.offset() != positions[p]:
                    raise RuntimeError("unexpected gap in Kafka offsets")
                positions[p] += 1
                batch.append(msg)
            if batch:
                counts = persist_batch(db, consumer, batch)
                totals.inserted += counts.inserted
                totals.duplicates += counts.duplicates
                totals.rejected += counts.rejected
                deadline = monotonic() + 30
        return totals
    finally:
        consumer.close()


def main() -> int:
    for attempt in range(3):
        try:
            with connect() as db:
                print(drain(db))
            return 0
        except psycopg.OperationalError:
            if attempt < 2:
                print("Database unavailable, resuming from committed offsets", file=sys.stderr)
                sleep(2 ** attempt)
                continue
            print("Database unavailable after three attempts", file=sys.stderr)
        except psycopg.Error as exc:
            print(f"Database write failed (SQLSTATE {exc.sqlstate})", file=sys.stderr)
        except (KafkaException, RuntimeError, TimeoutError) as exc:
            print(f"Processing stopped: {exc}", file=sys.stderr)
        return 1
    return 1


if __name__ == "__main__":
    sys.exit(main())
