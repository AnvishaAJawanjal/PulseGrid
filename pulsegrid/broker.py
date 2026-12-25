from collections import Counter, deque
from time import monotonic, sleep

from confluent_kafka import Consumer, KafkaError, KafkaException, Message, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from .schema import Event, decode
from .simulator import simulate

LOCAL = {"bootstrap.servers": "127.0.0.1:9092"}
TOPIC = "telemetry.raw"
PARTITIONS = 3


def ensure_topic() -> None:
    admin = AdminClient(LOCAL)
    spec = NewTopic(TOPIC, PARTITIONS, 1, config={
        "retention.ms": "86400000", "retention.bytes": "104857600",
    })
    try:
        admin.create_topics([spec], request_timeout=15)[TOPIC].result()
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
    # Creation may complete before metadata for every leader is available.
    for _ in range(20):
        topic = admin.list_topics(TOPIC, timeout=5).topics.get(TOPIC)
        if topic and not topic.error and len(topic.partitions) == PARTITIONS:
            if all(p.leader >= 0 for p in topic.partitions.values()):
                return
        sleep(0.25)
    raise RuntimeError(f"expected {TOPIC} with three ready partitions")


class Verifier:
    def __init__(self, events: list[Event]) -> None:
        self.pending: dict[str, deque[Event]] = {}
        self.seen: set[str] = set()
        self.routes: dict[str, int] = {}
        self.counts: Counter[int] = Counter()
        for event in events:
            self.pending.setdefault(event.vehicle_id, deque()).append(event)

    def accept(self, partition: int, key: bytes | None, data: bytes | None) -> None:
        event = decode(key, data)
        if event.event_id in self.seen:
            raise ValueError("duplicate event_id")
        vehicle = event.vehicle_id
        if self.routes.get(vehicle, partition) != partition:
            raise ValueError("vehicle changed partitions")
        queue = self.pending.get(vehicle)
        if not queue or queue[0].sequence != event.sequence:
            raise ValueError("sequence gap or unexpected vehicle order")
        if queue[0] != event:
            raise ValueError("payload differs from simulated event")
        queue.popleft()
        self.routes[vehicle] = partition
        self.seen.add(event.event_id)
        self.counts[partition] += 1


def publish(events: list[Event], paced: bool) -> None:
    producer = Producer({**LOCAL, "enable.idempotence": True, "message.timeout.ms": 15000})
    failures = []

    def delivered(error: KafkaError | None, message: Message) -> None:
        if error:
            failures.append(error)

    start = monotonic()
    for event in events:
        if paced:
            sleep(max(0, start + event.sequence - monotonic()))
        producer.produce(TOPIC, key=event.vehicle_id.encode(),
                         value=event.model_dump_json().encode(), on_delivery=delivered)
        producer.poll(0)
    if producer.flush(20) or failures:
        raise RuntimeError(f"delivery failed: {failures[:1] or 'flush timeout'}")


def high_offset(consumer: Consumer, tp: TopicPartition) -> int:
    # Topic creation can finish before the broker serves offset requests.
    for attempt in range(20):
        try:
            return consumer.get_watermark_offsets(tp, timeout=5)[1]
        except KafkaException as exc:
            if attempt == 19 or exc.args[0].code() not in {
                KafkaError.NOT_LEADER_FOR_PARTITION, KafkaError.LEADER_NOT_AVAILABLE,
                KafkaError.UNKNOWN_TOPIC_OR_PART,
            }:
                raise
            sleep(0.25)
    raise RuntimeError("partition unavailable")


def run(seed: int = 42, paced: bool = False) -> Verifier:
    events = simulate(seed)
    ensure_topic()
    check = Verifier(events)
    consumer = Consumer({**LOCAL, "group.id": "pulsegrid-verification",
                         "enable.auto.commit": False, "auto.offset.reset": "error"})
    try:
        partitions = [TopicPartition(TOPIC, i) for i in range(PARTITIONS)]
        for tp in partitions:
            tp.offset = high_offset(consumer, tp)
        consumer.assign(partitions)
        publish(events, paced)
        ends = {tp.partition: high_offset(consumer, tp)
                for tp in partitions}
        remaining = sum(ends[tp.partition] - tp.offset for tp in partitions)
        deadline = monotonic() + 30
        while remaining:
            if monotonic() >= deadline:
                raise TimeoutError(f"{remaining} records still outstanding")
            msg = consumer.poll(1)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())
            try:
                check.accept(msg.partition(), msg.key(), msg.value())
            except ValueError as exc:
                raise ValueError(f"rejected partition {msg.partition()} offset "
                                 f"{msg.offset()}: {exc}") from None
            remaining -= 1
        if len(check.seen) != len(events):
            raise RuntimeError("incomplete batch")
        return check
    finally:
        consumer.close()
