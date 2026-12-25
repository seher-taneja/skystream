"""Kafka adapters for the detectors: a consumer that rewinds on start, and the alert publisher."""

import asyncio
import json
import logging
import time
from collections.abc import Callable, Sequence
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRebalanceListener
from aiokafka.errors import KafkaError

from skystream_ingest.alerts import Alert
from skystream_ingest.detector_service import AlertSinkUnavailable
from skystream_ingest.kafka_io import STOP_TIMEOUT_S, AiokafkaSource

log = logging.getLogger(__name__)


class _RewindOnAssign(ConsumerRebalanceListener):  # type: ignore[misc,unused-ignore]
    """Whenever partitions are assigned, move each one to the first message from `rewind_s`
    seconds ago (Kafka can look offsets up by timestamp). A partition with nothing newer than that
    starts at its end."""

    def __init__(self, consumer: AIOKafkaConsumer, rewind_s: float, now: Callable[[], float]):
        self._consumer = consumer
        self._rewind_s = rewind_s
        self._now = now

    async def on_partitions_revoked(self, revoked: Any) -> None:
        return None

    async def on_partitions_assigned(self, assigned: Any) -> None:
        partitions = list(assigned)
        if not partitions:
            return
        target_ms = int((self._now() - self._rewind_s) * 1000)
        try:
            found = await self._consumer.offsets_for_times({tp: target_ms for tp in partitions})
            for tp, result in found.items():
                if result is None:
                    await self._consumer.seek_to_end(tp)
                else:
                    self._consumer.seek(tp, result.offset)
            log.info("rewound %d partitions to %.0f s ago", len(partitions), self._rewind_s)
        except (KafkaError, OSError) as error:
            # Keep the default position (committed offsets, else the end) rather than fail.
            log.warning("could not rewind (%s); starting from the committed position", error)


class RewindingSource(AiokafkaSource):
    """The db-writer's consumer (manual commits, batching, lag) that starts 15 minutes back."""

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        group_id: str,
        *,
        rewind_s: float,
        now: Callable[[], float] = time.time,
    ) -> None:
        super().__init__(bootstrap_servers, topic, group_id, start_from="latest")
        self._rewind_s = rewind_s
        self._now = now

    async def _ensure_started(self) -> AIOKafkaConsumer:
        if self._consumer is None:
            consumer = AIOKafkaConsumer(
                bootstrap_servers=self._bootstrap_servers,
                group_id=self._group_id,
                enable_auto_commit=False,
                auto_offset_reset="latest",
            )
            consumer.subscribe(
                [self._topic], listener=_RewindOnAssign(consumer, self._rewind_s, self._now)
            )
            await consumer.start()
            self._consumer = consumer
        return self._consumer


class KafkaAlertSink:
    """Publishes alerts to alerts.v1, keyed by icao24 so one aircraft's alerts stay in order."""

    def __init__(self, bootstrap_servers: str, topic: str) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._topic = topic
        self._producer: AIOKafkaProducer | None = None

    async def _ensure_started(self) -> AIOKafkaProducer:
        if self._producer is None:
            producer = AIOKafkaProducer(
                bootstrap_servers=self._bootstrap_servers, enable_idempotence=True, acks="all"
            )
            await producer.start()
            self._producer = producer
        return self._producer

    async def publish(self, alerts: Sequence[Alert]) -> None:
        try:
            producer = await self._ensure_started()
            pending = [
                await producer.send(
                    self._topic,
                    key=alert.icao24.encode(),
                    value=json.dumps(alert.to_dict(), separators=(",", ":")).encode(),
                )
                for alert in alerts
            ]
            await asyncio.gather(*pending)
        except (KafkaError, OSError) as error:
            raise AlertSinkUnavailable(type(error).__name__) from None

    async def close(self) -> None:
        producer, self._producer = self._producer, None
        if producer is not None:
            try:
                await asyncio.wait_for(producer.stop(), timeout=STOP_TIMEOUT_S)
            except (TimeoutError, KafkaError, OSError) as error:
                log.warning("alert producer did not stop cleanly: %s", error)
