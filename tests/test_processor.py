from unittest.mock import MagicMock, Mock

import psycopg
import pytest
from confluent_kafka import KafkaError, KafkaException

from pulsegrid.processor import persist_batch
from pulsegrid.simulator import simulate


def message(offset: int) -> Mock:
    msg = Mock()
    msg.topic.return_value = "telemetry.raw"
    msg.partition.return_value = 1
    msg.offset.return_value = offset
    msg.key.return_value = b"veh-0001"
    msg.value.return_value = simulate(ticks=1)[0].model_dump_json().encode()
    return msg


def test_failed_database_commit_never_acknowledged() -> None:
    db = MagicMock()
    db.info.transaction_status = psycopg.pq.TransactionStatus.IDLE
    db.transaction.return_value.__exit__.side_effect = psycopg.OperationalError()
    consumer = Mock()
    with pytest.raises(psycopg.OperationalError):
        persist_batch(db, consumer, [message(5)])
    consumer.commit.assert_not_called()


def test_offset_failure_after_commit_is_reported() -> None:
    db = MagicMock()
    db.info.transaction_status = psycopg.pq.TransactionStatus.IDLE
    db.cursor.return_value.__enter__.return_value.rowcount = 2
    consumer = Mock()

    def acknowledge(offsets: list, asynchronous: bool) -> list:
        db.transaction.return_value.__exit__.assert_called_once()
        assert not asynchronous
        assert [(tp.partition, tp.offset) for tp in offsets] == [(1, 7)]
        return [Mock(error=KafkaError(KafkaError.REQUEST_TIMED_OUT))]

    consumer.commit.side_effect = acknowledge
    with pytest.raises(KafkaException):
        persist_batch(db, consumer, [message(5), message(6)])
