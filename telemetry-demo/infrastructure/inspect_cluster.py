"""Inspect actual broker and partition placement; useful for learning and tests."""
import json
import os
from confluent_kafka.admin import AdminClient
from infrastructure.provision_topics import BOOTSTRAP


def snapshot():
    admin = AdminClient({'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', BOOTSTRAP)})
    topic = os.getenv('KAFKA_TELEMETRY_TOPIC', 'equipment.telemetry')
    metadata = admin.list_topics(timeout=10)
    result = metadata.topics[topic]
    if result.error:
        raise RuntimeError(result.error)
    return {'brokers': sorted(metadata.brokers), 'topic': topic,
            'partitions': [{'partition': p.id, 'leader': p.leader, 'replicas': p.replicas, 'isr': p.isrs}
                           for p in sorted(result.partitions.values(), key=lambda p: p.id)]}


if __name__ == '__main__':
    print(json.dumps(snapshot(), indent=2))
