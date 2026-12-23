"""Real Kafka round trip. Skipped unless KAFKA_BOOTSTRAP_SERVERS is set.

Run it locally against the compose stack:
    KAFKA_BOOTSTRAP_SERVERS=localhost:9094 pytest tests/test_kafka_integration.py
CI runs it against an apache/kafka:4.4.0 service container.
"""

import json
import os
import uuid
from pathlib import Path

import pytest
from aiokafka import AIOKafkaConsumer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

from skystream_ingest.clock import SystemClock
from skystream_ingest.kafka_sink import AiokafkaSink
from skystream_ingest.publisher import BufferedPublisher
from skystream_ingest.recorder import HourlyRecorder
from skystream_ingest.replay import run as replay_run
from skystream_ingest.schema import position_violations
from tests.fakes import make_event

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS")

pytestmark = [
    pytest.mark.anyio,
    pytest.mark.skipif(not BOOTSTRAP, reason="KAFKA_BOOTSTRAP_SERVERS is not set"),
]


async def new_topic() -> str:
    assert BOOTSTRAP is not None
    topic = f"positions.v1.test.{uuid.uuid4().hex[:8]}"
    admin = AIOKafkaAdminClient(bootstrap_servers=BOOTSTRAP)
    await admin.start()
    try:
        await admin.create_topics([NewTopic(topic, num_partitions=2, replication_factor=1)])
    finally:
        await admin.close()
    return topic


async def test_a_recorded_file_replays_into_kafka_as_replay_events(tmp_path: Path) -> None:
    assert BOOTSTRAP is not None
    topic = await new_topic()
    recorder = HourlyRecorder(tmp_path, SystemClock())
    recorder.record([make_event("aaaaaa", t=1), make_event("bbbbbb", t=2)])
    recorder.close()
    files = list(tmp_path.glob("*.jsonl.gz"))

    assert await replay_run(files, 1000.0, BOOTSTRAP, topic) == 0

    consumer = AIOKafkaConsumer(
        topic, bootstrap_servers=BOOTSTRAP, auto_offset_reset="earliest", group_id=None
    )
    await consumer.start()
    try:
        messages = [await consumer.getone() for _ in range(2)]
    finally:
        await consumer.stop()
    values = [json.loads(m.value) for m in messages]
    assert sorted(v["icao24"] for v in values) == ["aaaaaa", "bbbbbb"]
    assert {v["source"] for v in values} == {"replay"}
    assert all(position_violations(v) == [] for v in values)


async def test_events_round_trip_with_key_and_schema_valid_value() -> None:
    assert BOOTSTRAP is not None
    topic = await new_topic()

    publisher = BufferedPublisher(AiokafkaSink(BOOTSTRAP, topic), SystemClock())
    result = await publisher.publish(
        [make_event("aaaaaa", t=1), make_event("bbbbbb", t=2), make_event("aaaaaa", t=3)]
    )
    assert (result.delivered, result.buffered) == (3, 0)
    assert await publisher.close() == 0

    consumer = AIOKafkaConsumer(
        topic, bootstrap_servers=BOOTSTRAP, auto_offset_reset="earliest", group_id=None
    )
    await consumer.start()
    try:
        messages = [await consumer.getone() for _ in range(3)]
    finally:
        await consumer.stop()

    for message in messages:
        value = json.loads(message.value)
        assert message.key.decode() == value["icao24"]
        assert position_violations(value) == []
    # Same key, same partition: the two aaaaaa reports keep their order.
    a_times = [json.loads(m.value)["t_position"] for m in messages if m.key == b"aaaaaa"]
    assert a_times == sorted(a_times)
    assert len({m.partition for m in messages if m.key == b"aaaaaa"}) == 1
