import asyncio
import logging
import os
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

log = logging.getLogger(__name__)


class Publisher:
    def __init__(self):
        self.topic = os.getenv('KAFKA_TELEMETRY_TOPIC', 'equipment.telemetry')
        self.bootstrap = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
        self.producer = Producer({'bootstrap.servers': self.bootstrap, 'enable.idempotence': True,
                                  'acks': 'all', 'queue.buffering.max.messages': 1000,
                                  'message.timeout.ms': 30000})
        self.count = 0

    async def initialize(self):
        for attempt in range(12):
            try:
                admin = AdminClient({'bootstrap.servers': self.bootstrap})
                futures = admin.create_topics([NewTopic(self.topic, num_partitions=3, replication_factor=1,
                    config={'retention.ms': '604800000', 'cleanup.policy': 'delete', 'min.insync.replicas': '1'})])
                for future in futures.values():
                    try:
                        await asyncio.to_thread(future.result, 15)
                    except Exception as exc:
                        if 'TOPIC_ALREADY_EXISTS' not in str(exc):
                            raise
                metadata = await asyncio.to_thread(admin.list_topics, self.topic, timeout=10)
                if len(metadata.topics[self.topic].partitions) != 3:
                    raise ValueError('topic must have exactly three partitions')
                log.info('Kafka ready; topic=%s partitions=3', self.topic)
                return
            except Exception:
                log.exception('Kafka startup attempt %s failed', attempt + 1)
                await asyncio.sleep(min(2**attempt, 10))
        raise RuntimeError('Kafka unavailable after bounded retries')

    async def send(self, key, payload):
        # Await delivery per machine: at most fleet-size in-flight payloads. Retries preserve bytes/UUID.
        while True:
            completed = asyncio.get_running_loop().create_future()
            def callback(error, message):
                if not completed.done():
                    completed.set_result(error)
            try:
                self.producer.produce(self.topic, key=key.encode(), value=payload, on_delivery=callback)
            except BufferError:
                self.producer.poll(0)
                await asyncio.sleep(.1)
                continue
            while not completed.done():
                self.producer.poll(0)
                await asyncio.sleep(.01)
            error = completed.result()
            if error is None:
                self.count += 1
                return
            log.error('Publication failed for %s; retrying original event: %s', key, error)
            await asyncio.sleep(1)

    def close(self):
        remaining = self.producer.flush(10)
        if remaining:
            log.error('%s undelivered messages at shutdown', remaining)
