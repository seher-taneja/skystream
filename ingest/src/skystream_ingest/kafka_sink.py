"""The real Kafka sink, built on aiokafka. Verified by the integration test against Kafka 4.4.0."""

import asyncio
import logging
from collections.abc import Sequence

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from skystream_ingest.publisher import Record

log = logging.getLogger(__name__)

STOP_TIMEOUT_S = 10.0


class AiokafkaSink:
    """Idempotent producer, acks=all, ~20 ms batching (docs/design.md).

    The producer starts on first use, so the collector can start while Kafka is still down.
    """

    def __init__(self, bootstrap_servers: str, topic: str) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._topic = topic
        self._producer: AIOKafkaProducer | None = None

    async def _ensure_started(self) -> AIOKafkaProducer:
        if self._producer is None:
            producer = AIOKafkaProducer(
                bootstrap_servers=self._bootstrap_servers,
                enable_idempotence=True,
                acks="all",
                linger_ms=20,
            )
            await producer.start()
            self._producer = producer
        return self._producer

    async def send_batch(self, records: Sequence[Record]) -> list[Record]:
        try:
            producer = await self._ensure_started()
        except (KafkaError, OSError) as error:
            log.warning("kafka not reachable at %s: %s", self._bootstrap_servers, error)
            return list(records)

        # Queue everything first (fast), then wait for all acknowledgements together.
        pending: list[tuple[int, asyncio.Future[object]]] = []
        failed: set[int] = set()
        for index, record in enumerate(records):
            try:
                future = await producer.send(self._topic, key=record.key, value=record.value)
            except (KafkaError, OSError) as error:
                log.warning("kafka send rejected: %s", error)
                failed.add(index)
                continue
            pending.append((index, future))

        outcomes = await asyncio.gather(*(f for _, f in pending), return_exceptions=True)
        for (index, _), outcome in zip(pending, outcomes, strict=True):
            if isinstance(outcome, BaseException):
                log.warning("kafka delivery failed: %s", outcome)
                failed.add(index)
        # Return in the original order so per-aircraft ordering survives a retry.
        return [record for index, record in enumerate(records) if index in failed]

    async def stop(self) -> None:
        producer, self._producer = self._producer, None
        if producer is None:
            return
        try:
            await asyncio.wait_for(producer.stop(), timeout=STOP_TIMEOUT_S)
        except (TimeoutError, KafkaError, OSError) as error:
            log.warning("kafka producer did not stop cleanly: %s", error)
