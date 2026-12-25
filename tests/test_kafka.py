import os
from uuid import uuid4

import pytest
from confluent_kafka.admin import AdminClient

from pulsegrid import broker
from pulsegrid.schema import FLEET


@pytest.mark.skipif(os.getenv("PULSEGRID_INTEGRATION") != "1", reason="requires local Kafka")
def test_fresh_topic_and_replay(monkeypatch: pytest.MonkeyPatch) -> None:
    topic = f"pulsegrid.test.{uuid4().hex}"
    monkeypatch.setattr(broker, "TOPIC", topic)
    admin = AdminClient(broker.LOCAL)
    try:
        first = broker.run()
        second = broker.run()
        assert first.seen == second.seen
        assert len(first.seen) == 1000
        assert set(first.routes) == set(FLEET)
        assert first.routes == second.routes
        assert len(first.counts) == 3
    finally:
        admin.delete_topics([topic], request_timeout=15)[topic].result()
