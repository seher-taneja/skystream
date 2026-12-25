"""Kafka -> detectors -> Kafka, for real, with a restart in the middle. Skipped unless Kafka is set.

Locally, with the compose stack up (`make up`):
    KAFKA_BOOTSTRAP_SERVERS=localhost:9094 pytest tests/test_detectors_integration.py

The test creates its own uniquely named topics and consumer group, so live topics are untouched.
It feeds one emergency flight to the detectors in two halves, stopping the service between the
halves (it has published an open alert by then). The second service starts with an empty engine,
rewinds to the start of the flight, rebuilds its state and finishes the job. Then it checks that
every alert state an uninterrupted run would have produced is in alerts.v1 (nothing lost), that
there is still exactly one alert ID (nothing duplicated), and that it ends closed.
"""

import asyncio
import json
import os
import uuid
from datetime import timedelta

import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

from skystream_ingest.clock import SystemClock
from skystream_ingest.detector_service import DetectorService
from skystream_ingest.events import PositionEvent
from skystream_ingest.kafka_detect_io import KafkaAlertSink, RewindingSource
from skystream_ingest.observability import HealthState
from tests.detect_fakes import FakeDetectorMetrics
from tests.synthetic import T0, fly, make_engine, run, squawk_profile

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS")

pytestmark = [
    pytest.mark.anyio,
    pytest.mark.skipif(not BOOTSTRAP, reason="KAFKA_BOOTSTRAP_SERVERS is not set"),
]

RANK = {"open": 1, "updated": 2, "closed": 3}
SPLIT = 200  # seconds into the flight where the first service is stopped


def flight() -> list[PositionEvent]:
    return fly(squawk_profile("7700", 120, 420), duration_s=900, spacing_s=5)


async def make_topic(admin: AIOKafkaAdminClient, prefix: str) -> str:
    topic = f"{prefix}.{uuid.uuid4().hex[:8]}"
    await admin.create_topics([NewTopic(topic, num_partitions=2, replication_factor=1)])
    return topic


async def produce(topic: str, events: list[PositionEvent]) -> None:
    assert BOOTSTRAP is not None
    producer = AIOKafkaProducer(bootstrap_servers=BOOTSTRAP)
    await producer.start()
    try:
        for event in events:
            # the message timestamp is the event time, so "15 minutes ago" can be looked up
            await producer.send_and_wait(
                topic,
                key=event.icao24.encode(),
                value=json.dumps(event.to_dict()).encode(),
                timestamp_ms=int(event.t_position.timestamp() * 1000),
            )
    finally:
        await producer.stop()


def new_service(
    positions: str, alerts: str, group: str
) -> tuple[DetectorService, FakeDetectorMetrics]:
    assert BOOTSTRAP is not None
    clock = SystemClock()
    metrics = FakeDetectorMetrics()
    service = DetectorService(
        source=RewindingSource(
            BOOTSTRAP,
            positions,
            group,
            rewind_s=900,
            now=lambda: (T0 + timedelta(seconds=600)).timestamp(),  # "now" is 10 minutes in
        ),
        sink=KafkaAlertSink(BOOTSTRAP, alerts),
        engine=make_engine(),
        metrics=metrics,
        health=HealthState(started_at=clock.monotonic(), max_age_s=120.0),
        clock=clock,
        batch_wait_s=0.2,
        expire_interval_s=3600.0,  # no expiry during the test
    )
    return service, metrics


async def published(metrics: FakeDetectorMetrics, expected: int) -> None:
    async def wait() -> None:
        while sum(metrics.alerts_by_kind_status.values()) < expected:
            await asyncio.sleep(0.1)

    await asyncio.wait_for(wait(), timeout=60)


async def read_all(topic: str, count: int) -> list[dict[str, str]]:
    assert BOOTSTRAP is not None
    consumer = AIOKafkaConsumer(
        topic, bootstrap_servers=BOOTSTRAP, auto_offset_reset="earliest", enable_auto_commit=False
    )
    await consumer.start()
    try:
        records: list[dict[str, str]] = []
        deadline = asyncio.get_running_loop().time() + 60
        while len(records) < count and asyncio.get_running_loop().time() < deadline:
            batch = await consumer.getmany(timeout_ms=500)
            for messages in batch.values():
                records.extend(json.loads(m.value) for m in messages)
        return records
    finally:
        await consumer.stop()


async def test_restarting_the_detectors_mid_flight_loses_and_duplicates_no_alert() -> None:
    assert BOOTSTRAP is not None
    events = flight()
    first_half = [e for e in events if (e.t_position - T0).total_seconds() <= SPLIT]
    expected_first = run(first_half)
    expected_all = run(events)
    assert expected_first and expected_all[-1].status == "closed"

    admin = AIOKafkaAdminClient(bootstrap_servers=BOOTSTRAP)
    await admin.start()
    try:
        positions = await make_topic(admin, "it.positions")
        alerts = await make_topic(admin, "it.alerts")
    finally:
        await admin.close()
    group = f"detectors-it-{uuid.uuid4().hex[:8]}"

    # first service: sees the first half, publishes the open alert, then is stopped
    await produce(positions, first_half)
    first, first_metrics = new_service(positions, alerts, group)
    task = asyncio.create_task(first.run())
    await published(first_metrics, len(expected_first))
    first.request_stop()
    await asyncio.wait_for(task, timeout=30)

    # second service: an empty engine, rewinds to the start, rebuilds, carries on
    await produce(positions, [e for e in events if e not in first_half])
    second, second_metrics = new_service(positions, alerts, group)
    task = asyncio.create_task(second.run())
    await published(second_metrics, len(expected_all))
    second.request_stop()
    await asyncio.wait_for(task, timeout=30)

    records = await read_all(alerts, len(expected_first) + len(expected_all))
    assert len(records) == len(expected_first) + len(expected_all)

    ids = {r["alert_id"] for r in records}
    assert ids == {a.alert_id for a in expected_all}  # one alert, same ID in both runs
    seen = {(r["status"], r["t_updated"]) for r in records}
    wanted = {(a.status, a.to_dict()["t_updated"]) for a in expected_all}
    assert wanted <= seen  # every state of an uninterrupted run is present: nothing lost
    last = max(records, key=lambda r: (r["t_updated"], RANK[r["status"]]))
    assert last["status"] == "closed"
    assert all(r["icao24"] == "a1b2c3" for r in records)
