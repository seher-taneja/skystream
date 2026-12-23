"""Kafka -> db-writer -> TimescaleDB, for real. Skipped unless both are configured.

Locally, with the compose stack up (`make up`):
    KAFKA_BOOTSTRAP_SERVERS=localhost:9094 POSTGRES_HOST=localhost \
    POSTGRES_USER=... POSTGRES_PASSWORD=... POSTGRES_DB=... \
    pytest tests/test_db_writer_integration.py
(the password stays in your shell; never put it in a file in this repository).

The test stores rows dated 2020-01-01 with icao24 in ee0000..ee01f3, and removes exactly those
rows afterwards. Live data is never touched.
"""

import asyncio
import os
import uuid
from datetime import UTC, datetime, timedelta

import asyncpg
import pytest
from aiokafka import AIOKafkaConsumer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

from skystream_ingest.clock import SystemClock
from skystream_ingest.db_writer import DbWriter, Message, WriterSettings
from skystream_ingest.events import PositionEvent
from skystream_ingest.kafka_io import AiokafkaDeadLetters, AiokafkaSource
from skystream_ingest.kafka_sink import AiokafkaSink
from skystream_ingest.observability import HealthState
from skystream_ingest.pg_store import AsyncpgStore
from skystream_ingest.publisher import BufferedPublisher
from tests.writer_fakes import FakeWriterMetrics

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS")
CONFIGURED = bool(BOOTSTRAP and os.environ.get("POSTGRES_HOST") and os.environ.get("POSTGRES_DB"))

pytestmark = [
    pytest.mark.anyio,
    pytest.mark.skipif(not CONFIGURED, reason="Kafka and PostgreSQL settings are not set"),
]

T0 = datetime(2020, 1, 1, tzinfo=UTC)
COUNT = 500


def events() -> list[PositionEvent]:
    return [
        PositionEvent(
            icao24=f"ee{i:04x}",
            source="replay",
            lat=30.0 + i / 1000,
            lon=-97.0,
            on_ground=False,
            t_position=T0 + timedelta(seconds=i),
            t_received=T0 + timedelta(seconds=i + 1),
            callsign=f"TST{i % 1000:03d}",
            alt_baro_ft=30000,
            gs_kt=450.5,
        )
        for i in range(COUNT)
    ]


async def make_topic(admin: AIOKafkaAdminClient, prefix: str) -> str:
    topic = f"{prefix}.{uuid.uuid4().hex[:8]}"
    await admin.create_topics([NewTopic(topic, num_partitions=2, replication_factor=1)])
    return topic


async def count_rows(settings: WriterSettings) -> int:
    connection = await asyncpg.connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        user=settings.postgres_user,
        password=settings.postgres_password,
        database=settings.postgres_db,
    )
    try:
        return int(
            await connection.fetchval(
                "SELECT count(*) FROM positions "
                "WHERE icao24 BETWEEN 'ee0000' AND 'ee01f3' AND t_position < '2021-01-01'"
            )
        )
    finally:
        await connection.close()


async def remove_test_rows(settings: WriterSettings) -> None:
    connection = await asyncpg.connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        user=settings.postgres_user,
        password=settings.postgres_password,
        database=settings.postgres_db,
    )
    try:
        await connection.execute(
            "DELETE FROM positions "
            "WHERE icao24 BETWEEN 'ee0000' AND 'ee01f3' AND t_position < '2021-01-01'"
        )
    finally:
        await connection.close()


async def test_the_same_500_events_sent_twice_leave_exactly_500_rows() -> None:
    assert BOOTSTRAP is not None
    env = dict(os.environ)
    base = WriterSettings.from_env(env)
    admin = AIOKafkaAdminClient(bootstrap_servers=BOOTSTRAP)
    await admin.start()
    try:
        topic = await make_topic(admin, "positions.v1.itest")
        dlq_topic = await make_topic(admin, "positions.dlq.itest")
    finally:
        await admin.close()

    clock = SystemClock()
    producer = BufferedPublisher(AiokafkaSink(BOOTSTRAP, topic), clock)
    sent = events()
    for _ in range(2):  # the same 500 events, twice
        assert (await producer.publish(sent)).delivered == COUNT
    # One message that is not a position at all.
    raw = AiokafkaDeadLetters(BOOTSTRAP, topic)
    await raw.send(Message(topic, 0, 0, b"junk", b"this is not json"), "test")
    await raw.close()
    assert await producer.close() == 0

    metrics = FakeWriterMetrics()
    writer = DbWriter(
        source=AiokafkaSource(BOOTSTRAP, topic, f"itest-{uuid.uuid4().hex[:8]}"),
        store=AsyncpgStore(
            host=base.postgres_host,
            port=base.postgres_port,
            user=base.postgres_user,
            password=base.postgres_password,
            database=base.postgres_db,
        ),
        dead_letters=AiokafkaDeadLetters(BOOTSTRAP, dlq_topic),
        metrics=metrics,
        health=HealthState(started_at=clock.monotonic(), max_age_s=120.0),
        clock=clock,
    )
    try:
        task = asyncio.create_task(writer.run())
        for _ in range(300):  # up to 30 s
            await asyncio.sleep(0.1)
            seen = sum(inserted + dupes for _, inserted, dupes in metrics.batches)
            if seen >= 2 * COUNT and metrics.dead_lettered_by_reason:
                break
        writer.request_stop()
        await asyncio.wait_for(task, timeout=20)

        assert await count_rows(base) == COUNT
        assert sum(i for _, i, _ in metrics.batches) == COUNT  # stored once ...
        assert sum(d for _, _, d in metrics.batches) == COUNT  # ... the other 500 were duplicates
        assert dict(metrics.dead_lettered_by_reason) == {"not_json": 1}

        consumer = AIOKafkaConsumer(
            dlq_topic, bootstrap_servers=BOOTSTRAP, auto_offset_reset="earliest", group_id=None
        )
        await consumer.start()
        try:
            dead = await asyncio.wait_for(consumer.getone(), timeout=10)
        finally:
            await consumer.stop()
        assert dead.value == b"this is not json"  # the original bytes, untouched
        assert dict(dead.headers)["reason"] == b"not_json"
    finally:
        await remove_test_rows(base)
