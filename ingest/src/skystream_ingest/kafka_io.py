"""The real Kafka consumer and dead-letter producer for the db-writer (aiokafka)."""

import asyncio
import logging
import time

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import CommitFailedError, KafkaError

from skystream_ingest.db_writer import CommitFailed, DeadLettersUnavailable, Message

log = logging.getLogger(__name__)

STOP_TIMEOUT_S = 10.0


class AiokafkaSource:
    """A consumer-group member that commits offsets only when told to."""

    def __init__(
        self, bootstrap_servers: str, topic: str, group_id: str, start_from: str = "earliest"
    ) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._topic = topic
        self._group_id = group_id
        self._start_from = start_from  # where a brand-new group starts: earliest or latest
        self._consumer: AIOKafkaConsumer | None = None

    async def _ensure_started(self) -> AIOKafkaConsumer:
        if self._consumer is None:
            consumer = AIOKafkaConsumer(
                self._topic,
                bootstrap_servers=self._bootstrap_servers,
                group_id=self._group_id,
                enable_auto_commit=False,  # we commit after the database insert, never before
                auto_offset_reset=self._start_from,
            )
            await consumer.start()
            self._consumer = consumer
        return self._consumer

    async def next_batch(self, max_records: int, max_wait_s: float) -> list[Message]:
        """Up to max_records messages, waiting at most max_wait_s (batching by size or time)."""
        try:
            consumer = await self._ensure_started()
        except (KafkaError, OSError) as error:
            log.warning("kafka not reachable at %s: %s", self._bootstrap_servers, error)
            await asyncio.sleep(max_wait_s)
            return []
        deadline = time.monotonic() + max_wait_s
        messages: list[Message] = []
        while len(messages) < max_records:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            fetched = await consumer.getmany(
                timeout_ms=max(1, int(remaining * 1000)),
                max_records=max_records - len(messages),
            )
            for records in fetched.values():
                messages.extend(
                    Message(r.topic, r.partition, r.offset, r.key, r.value) for r in records
                )
        return messages

    async def commit(self) -> None:
        if self._consumer is None:
            return
        try:
            await self._consumer.commit()
        except (CommitFailedError, KafkaError) as error:
            raise CommitFailed(type(error).__name__) from None

    async def lag(self) -> dict[int, int]:
        consumer = self._consumer
        if consumer is None:
            return {}
        lag: dict[int, int] = {}
        for tp in consumer.assignment():
            highwater = consumer.highwater(tp)
            if highwater is not None:
                lag[tp.partition] = max(0, highwater - await consumer.position(tp))
        return lag

    async def close(self) -> None:
        consumer, self._consumer = self._consumer, None
        if consumer is not None:
            try:
                await asyncio.wait_for(consumer.stop(), timeout=STOP_TIMEOUT_S)
            except (TimeoutError, KafkaError, OSError) as error:
                log.warning("kafka consumer did not stop cleanly: %s", error)


class AiokafkaDeadLetters:
    """Copies an unusable message to positions.dlq unchanged, with headers saying why."""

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

    async def send(self, message: Message, reason: str) -> None:
        headers = [
            ("reason", reason.encode()),
            ("source_topic", message.topic.encode()),
            ("source_partition", str(message.partition).encode()),
            ("source_offset", str(message.offset).encode()),
        ]
        try:
            producer = await self._ensure_started()
            await producer.send_and_wait(
                self._topic, key=message.key, value=message.value, headers=headers
            )
        except (KafkaError, OSError) as error:
            raise DeadLettersUnavailable(type(error).__name__) from None

    async def close(self) -> None:
        producer, self._producer = self._producer, None
        if producer is not None:
            try:
                await asyncio.wait_for(producer.stop(), timeout=STOP_TIMEOUT_S)
            except (TimeoutError, KafkaError, OSError) as error:
                log.warning("dead-letter producer did not stop cleanly: %s", error)
