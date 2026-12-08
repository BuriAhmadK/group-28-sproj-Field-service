"""Finite Kafka provisioning step. Runtime producers never create topics."""
import logging
import os
import time

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic, ResourceType
from pydantic import Field, model_validator

from common.config import StrictModel, load, logging_setup

BOOTSTRAP = 'broker-1:9092,broker-2:9092,broker-3:9092'
log = logging.getLogger(__name__)


class TopicSettings(StrictModel):
    partitions: int = Field(ge=1)
    replication_factor: int = Field(ge=1, le=3)
    min_insync_replicas: int = Field(ge=1)
    retention_ms: int = Field(gt=0)
    cleanup_policy: str

    @model_validator(mode='after')
    def consistency(self):
        if self.min_insync_replicas > self.replication_factor:
            raise ValueError('minimum ISR cannot exceed replication factor')
        if self.cleanup_policy != 'delete':
            raise ValueError('the raw telemetry topic requires delete cleanup')
        return self

    def topic_config(self):
        return {'retention.ms': str(self.retention_ms), 'cleanup.policy': self.cleanup_policy,
                'min.insync.replicas': str(self.min_insync_replicas)}


def settings():
    return TopicSettings.model_validate(load('kafka_topics.yaml'))


def validate_topic(admin, topic, expected, require_isr=False):
    metadata = admin.list_topics(timeout=10)
    if require_isr and set(metadata.brokers) != {1, 2, 3}:
        raise ValueError(f'expected three registered brokers, got {list(metadata.brokers)}')
    actual = metadata.topics.get(topic)
    if actual is None or actual.error:
        raise ValueError(f'topic {topic} is unavailable')
    if len(actual.partitions) != expected.partitions:
        raise ValueError('partition count differs from config; explicit migration required')
    for partition in actual.partitions.values():
        if len(partition.replicas) != expected.replication_factor:
            raise ValueError('replication factor differs from config; explicit reassignment required')
        if partition.leader < 0 or (require_isr and len(partition.isrs) != expected.replication_factor):
            raise ValueError('waiting for partition leaders and synchronized replicas')
    resource = ConfigResource(ResourceType.TOPIC, topic)
    actual_config = admin.describe_configs([resource], request_timeout=10)[resource].result(timeout=15)
    for key, value in expected.topic_config().items():
        if actual_config[key].value != value:
            raise ValueError(f'topic configuration drift: {key}; explicit admin change required')


def main():
    logging_setup()
    expected = settings()
    topic = os.getenv('KAFKA_TELEMETRY_TOPIC', 'equipment.telemetry')
    admin = AdminClient({'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', BOOTSTRAP)})
    for attempt in range(12):
        try:
            metadata = admin.list_topics(timeout=10)
            if set(metadata.brokers) != {1, 2, 3}:
                raise ValueError('waiting for all three brokers')
            future = admin.create_topics([NewTopic(topic, expected.partitions, expected.replication_factor,
                config=expected.topic_config())], request_timeout=15)[topic]
            try:
                future.result(timeout=20)
            except KafkaException as exc:
                if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    raise
            validate_topic(admin, topic, expected, require_isr=True)
            log.info('Topic ready: %s partitions=%s replicas=%s minimum_isr=%s', topic,
                     expected.partitions, expected.replication_factor, expected.min_insync_replicas)
            return
        except Exception:
            log.exception('Topic provisioning attempt %s failed', attempt + 1)
            time.sleep(min(2**attempt, 10))
    raise RuntimeError('Kafka topic provisioning failed; inspect cluster readiness or configuration drift')


if __name__ == '__main__':
    main()
