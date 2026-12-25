from unittest.mock import Mock

import pytest
from confluent_kafka import KafkaError

from pulsegrid import broker
from pulsegrid.schema import decode
from pulsegrid.simulator import simulate


@pytest.mark.parametrize("failure", ["timeout", "rejected"])
def test_failed_delivery(monkeypatch: pytest.MonkeyPatch, failure: str) -> None:
    producer = Mock()
    monkeypatch.setattr(broker, "Producer", lambda config: producer)
    producer.flush.return_value = int(failure == "timeout")
    event = simulate(ticks=1)[0]

    def send(topic: str, key: bytes, value: bytes, on_delivery: Mock) -> None:
        assert topic == "telemetry.raw"
        assert decode(key, value) == event
        if failure == "rejected":
            on_delivery(KafkaError(KafkaError.MSG_SIZE_TOO_LARGE), None)

    producer.produce.side_effect = send
    with pytest.raises(RuntimeError, match="delivery failed"):
        broker.publish([event], paced=False)
