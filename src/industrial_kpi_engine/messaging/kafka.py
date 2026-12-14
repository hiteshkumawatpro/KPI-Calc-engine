"""Transactional outbox publishing and independent, manual-offset consumers."""

from collections.abc import Callable, Generator, Sequence
from contextlib import closing, suppress
from itertools import islice, takewhile
from json import loads
from os import getenv
from threading import Event
from time import monotonic
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import (  # type: ignore[attr-defined]
    AdminClient,
    ConfigResource,
    NewTopic,
    ResourceType,
)
from pydantic import ValidationError

from industrial_kpi_engine.bucket_engine.calendar import ProductionCalendar
from industrial_kpi_engine.configuration.models import AppConfig, KafkaConfig
from industrial_kpi_engine.core.exceptions import ConfigurationError, KPIEngineError
from industrial_kpi_engine.core.logging import get_logger
from industrial_kpi_engine.messaging.results import OutputError, PublishedResult
from industrial_kpi_engine.state_engine.state_store import StateStore

_CATEGORY_TOPICS = {
    "yearly": "kpi_yearly",
    "monthly": "kpi_monthly",
    "shifts": "kpi_shifts",
    "variable_shift": "kpi_variable_shift",
}


def _settings(config: KafkaConfig) -> dict[str, Any]:
    settings = {
        "bootstrap.servers": getenv(config.bootstrap_servers_env, config.bootstrap_servers),
        "client.id": config.client_id,
        "security.protocol": config.security_protocol,
    }
    if config.security_protocol == "SASL_SSL":
        username, password = getenv(config.username_env), getenv(config.password_env)
        if not username or not password:
            raise ConfigurationError("Kafka SASL credentials are missing from the environment")
        settings.update(
            {
                "sasl.mechanism": config.sasl_mechanism,
                "sasl.username": username,
                "sasl.password": password,
            }
        )
    return settings


def _transactional_producer(config: AppConfig, *, categories: bool) -> Producer:
    kafka, output = config.kafka, config.output
    producer = Producer(
        {
            **_settings(kafka),
            "enable.idempotence": True,
            "acks": "all",
            "transactional.id": (
                f"{kafka.transactional_id}-calengine" if categories else kafka.transactional_id
            ),
            "transaction.timeout.ms": output.timeout_seconds * 3_000,
            "message.timeout.ms": output.timeout_seconds * 1_000,
            "message.send.max.retries": max(1, output.retries),
        }
    )
    producer.init_transactions(output.timeout_seconds)
    return producer


class KafkaPublisher:
    def __init__(self, config: AppConfig, state: StateStore, *, categories: bool = False) -> None:
        self.config, self.state = config, state
        self.categories = categories
        self.calendar = ProductionCalendar(config.calendar, config.shifts, allow_gaps=categories)
        self._producer: Producer | None = None
        self._topics_ready = False

    def _open(self) -> Producer:
        config, output = self.config.kafka, self.config.output
        settings = _settings(config)
        if not self._topics_ready:
            admin = AdminClient(settings)
            topics = (
                {topic: {"cleanup.policy": "compact"} for topic in _CATEGORY_TOPICS.values()}
                if self.categories
                else {
                    config.result_topic: {"cleanup.policy": "compact"},
                    config.revision_topic: {
                        "cleanup.policy": "delete",
                        "retention.ms": "-1",
                        "retention.bytes": "-1",
                    },
                }
            )
            for future in admin.create_topics(
                [
                    NewTopic(topic, 1, config.replication_factor, config=policy)
                    for topic, policy in topics.items()
                ],
                request_timeout=output.timeout_seconds,
            ).values():
                try:
                    future.result()
                except KafkaException as exc:
                    if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                        raise
            policies = {
                ConfigResource(ResourceType.TOPIC, topic): policy["cleanup.policy"]
                for topic, policy in topics.items()
            }
            actual = admin.describe_configs(list(policies), request_timeout=output.timeout_seconds)
            for resource, future in actual.items():
                if future.result()["cleanup.policy"].value != policies[resource]:
                    raise OutputError(
                        f"Topic {resource.name} requires cleanup.policy={policies[resource]}"
                    )
            self._topics_ready = True
        return _transactional_producer(self.config, categories=self.categories)

    def publish_batch(self) -> int:
        config, output = self.config.kafka, self.config.output
        with closing(self.state.get_pending_outbox()) as pending:
            if self.categories and (first := next(pending, None)) is not None:
                # Keep finalization and supersession in the same Kafka transaction.
                records = [
                    first,
                    *takewhile(lambda record: record.commit_id == first.commit_id, pending),
                ]
            else:
                records = list(islice(pending, output.batch_size))
        if not records:
            return 0
        failed = False
        acknowledged = 0

        def delivery(error: KafkaError | None, _: Any) -> None:
            nonlocal failed, acknowledged
            failed |= error is not None
            acknowledged += 1

        try:
            if self._producer is None:
                self._producer = self._open()
            producer = self._producer
            producer.begin_transaction()
            try:
                for record in records:
                    event = PublishedResult.from_outbox(record, self.state, self.calendar)
                    payload = event.model_dump_json(exclude_none=not self.categories).encode()
                    targets: tuple[str, ...]
                    if self.categories:
                        if event.category not in _CATEGORY_TOPICS:
                            raise OutputError("SQL KPI outbox record lacks a result category")
                        targets = (_CATEGORY_TOPICS[event.category],)
                    else:
                        targets = (config.result_topic, config.revision_topic)
                    for topic in targets:
                        producer.produce(topic, key=event.key, value=payload, on_delivery=delivery)
                    producer.poll(0)
                remaining = producer.flush(output.timeout_seconds)
                if (
                    remaining
                    or failed
                    or acknowledged != len(records) * (1 if self.categories else 2)
                ):
                    raise OutputError("Kafka did not acknowledge every outbox delivery")
            except BaseException:
                with suppress(KafkaException):
                    producer.abort_transaction(output.timeout_seconds)
                raise
            for attempt in range(output.retries + 1):
                try:
                    producer.commit_transaction(output.timeout_seconds)
                    break
                except KafkaException as exc:
                    if exc.args[0].txn_requires_abort():
                        with suppress(KafkaException):
                            producer.abort_transaction(output.timeout_seconds)
                        raise
                    if attempt == output.retries or not exc.args[0].retriable():
                        raise
            self.state.acknowledge_outbox(records)
            get_logger("output").info("kafka_outbox_acknowledged", records=len(records))
        except BaseException as exc:
            # Reinitialize the same producer identity on the next cycle to fence an unknown commit.
            self._producer = None
            if isinstance(exc, KafkaException | BufferError | TimeoutError | ValueError):
                raise OutputError(
                    "Kafka publication failed; the outbox batch remains pending"
                ) from exc
            raise
        return len(records)


def _result_topic_records(config: AppConfig) -> Generator[tuple[str, int, bytes, bytes | None]]:
    """Scan committed records up to a fixed end offset for each existing result partition."""
    timeout = config.output.timeout_seconds
    with closing(
        Consumer(
            {
                **_settings(config.kafka),
                "group.id": f"{config.kafka.client_id}-kpi-delete",
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                "enable.partition.eof": True,
                "isolation.level": "read_committed",
            }
        )
    ) as consumer:
        metadata = consumer.list_topics(timeout=timeout)
        assignments = []
        ends = {}
        for name in _CATEGORY_TOPICS.values():
            topic = metadata.topics.get(name)
            if topic is None:
                continue
            if topic.error is not None:
                raise KafkaException(topic.error)
            for number, partition in topic.partitions.items():
                if partition.error is not None:
                    raise KafkaException(partition.error)
                low, high = consumer.get_watermark_offsets(
                    TopicPartition(name, number),
                    timeout=timeout,
                )
                if low < high:
                    assignments.append(TopicPartition(name, number, low))
                    ends[name, number] = high
        if not assignments:
            return
        consumer.assign(assignments)
        deadline = monotonic() + timeout
        while ends:
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise OutputError("Timed out scanning Kafka result partitions")
            message = consumer.poll(min(remaining, 1))
            if message is None:
                continue
            topic_name, partition_id, offset = (
                message.topic(),
                message.partition(),
                message.offset(),
            )
            error = message.error()
            if error and error.code() != KafkaError._PARTITION_EOF:
                raise KafkaException(error)
            if topic_name is None or partition_id is None or offset is None:
                raise OutputError("Kafka result record has no partition position")
            position = topic_name, partition_id
            end_offset = ends.get(position)
            if end_offset is None or (error and offset < end_offset):
                continue
            deadline = monotonic() + timeout
            if not error and offset < end_offset:
                key = message.key()
                if key is None:
                    raise OutputError("Kafka result record has no key")
                yield topic_name, partition_id, key, message.value()
            if offset >= end_offset or (not error and offset + 1 == end_offset):
                del ends[position]


def delete_kpi_results(
    config: AppConfig, kpi_id: str, *, before_mutation: Callable[[int], None]
) -> tuple[int, int]:
    """Tombstone visible result keys only for the requested KPI."""
    keys: set[tuple[str, int, bytes]] = set()
    revision = 0
    try:
        with closing(_result_topic_records(config)) as records:
            for topic_name, partition, key, payload in records:
                position = topic_name, partition, key
                if payload is None:
                    keys.discard(position)
                    continue
                data = loads(payload)
                if not isinstance(data, dict) or not isinstance(data.get("kpi_id"), str):
                    raise OutputError("Kafka result record has no KPI ID")
                if data["kpi_id"] == kpi_id:
                    result = PublishedResult.model_validate(data)
                    if result.key != key:
                        raise OutputError("Kafka result key disagrees with its payload")
                    keys.add(position)
                    revision = max(revision, result.result_version)
        if keys:
            before_mutation(revision)
            _publish_tombstones(config, keys)
    except (KafkaException, BufferError, ValueError) as exc:
        raise OutputError("Kafka KPI deletion failed. Retry before restarting calengine") from exc
    return len(keys), revision


def _publish_tombstones(config: AppConfig, keys: set[tuple[str, int, bytes]]) -> None:
    output = config.output
    producer = _transactional_producer(config, categories=True)
    ordered = iter(sorted(keys))
    failures: list[KafkaError] = []
    acknowledged = 0

    def delivered(error: KafkaError | None, _: Any) -> None:
        nonlocal acknowledged
        acknowledged += 1
        if error is not None:
            failures.append(error)

    while batch := list(islice(ordered, output.batch_size)):
        failures.clear()
        acknowledged = 0
        producer.begin_transaction()
        try:
            for topic, partition, key in batch:
                producer.produce(
                    topic,
                    partition=partition,
                    key=key,
                    value=None,
                    on_delivery=delivered,
                )
                producer.poll(0)
            if producer.flush(output.timeout_seconds) or failures or acknowledged != len(batch):
                raise OutputError("Kafka did not acknowledge all KPI deletion records")
            producer.commit_transaction(output.timeout_seconds)
        except BaseException:
            with suppress(KafkaException):
                producer.abort_transaction(output.timeout_seconds)
            raise


def consume_results(
    config: AppConfig,
    group: str,
    write: Callable[[Sequence[PublishedResult]], None],
    stop: Event,
) -> None:
    """Read history and acknowledge precisely the successfully persisted offsets."""
    output = config.output
    try:
        with closing(
            Consumer(
                {
                    **_settings(config.kafka),
                    "group.id": group,
                    "isolation.level": "read_committed",
                    "auto.offset.reset": "earliest",
                    "enable.auto.commit": False,
                    "enable.auto.offset.store": False,
                }
            )
        ) as consumer:
            consumer.subscribe([config.kafka.revision_topic])
            while not stop.is_set():
                batch = consumer.consume(output.batch_size, timeout=1)
                if not batch:
                    continue
                records = []
                offsets: dict[tuple[str, int], int] = {}
                for item in batch:
                    if item.error():
                        raise KafkaException(item.error())
                    payload = item.value()
                    if payload is None:
                        raise OutputError("Unexpected null value on the Kafka history topic")
                    event = PublishedResult.model_validate_json(payload)
                    if item.key() != event.key:
                        raise OutputError("Kafka result key disagrees with its payload")
                    records.append(event)
                    topic, partition, offset = item.topic(), item.partition(), item.offset()
                    if topic is None or partition is None or offset is None or offset < 0:
                        raise OutputError("Kafka history record lacks a committable offset")
                    position = topic, partition
                    offsets[position] = max(offsets.get(position, 0), offset + 1)
                for attempt in range(output.retries + 1):
                    try:
                        write(records)
                        break
                    except KPIEngineError:
                        if attempt == output.retries or stop.wait(min(2**attempt, 8)):
                            raise
                committed = consumer.commit(
                    offsets=[
                        TopicPartition(topic, part, offset)
                        for (topic, part), offset in offsets.items()
                    ],
                    asynchronous=False,
                )
                if committed is None or any(item.error for item in committed):
                    raise OutputError("Kafka did not confirm the consumer offsets")
                get_logger("output").info(
                    "destination_batch_committed", group=group, records=len(records)
                )
    except (KafkaException, ValidationError) as exc:
        raise OutputError("Cannot consume Kafka history or commit its offsets") from exc
