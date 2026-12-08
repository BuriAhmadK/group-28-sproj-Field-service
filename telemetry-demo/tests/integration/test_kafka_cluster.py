"""Real cluster topology, controller election, replicated writes and recovery."""
import json
import os
import re
import subprocess
import time
from pathlib import Path

import pytest

pytestmark = [pytest.mark.integration, pytest.mark.skipif(os.getenv('RUN_INTEGRATION') != '1', reason='requires live Compose cluster')]
ROOT = Path(__file__).resolve().parents[2]


def compose(*args, timeout=60):
    return subprocess.check_output(['docker', 'compose', *args], cwd=ROOT, text=True, timeout=timeout)


def snapshot():
    return json.loads(compose('exec', '-T', 'simulator', 'python', '-m', 'infrastructure.inspect_cluster'))


def wait_for(check, timeout=120):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            if result := check():
                return result
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired, KeyError):
            pass
        time.sleep(2)
    raise AssertionError(f'cluster condition timed out after {timeout}s')


def controller_leader():
    output = compose('exec', '-T', 'broker-1', '/opt/kafka/bin/kafka-metadata-quorum.sh',
                     '--bootstrap-server', 'broker-1:9092', 'describe', '--status')
    return int(re.search(r'LeaderId:\s*(-?\d+)', output).group(1))


def publish_probe(partition, should_succeed):
    # Deliberately invalid test telemetry: archive it, but never create an equipment fault.
    code = '''import os,time,uuid,json
from confluent_kafka import Producer
p=Producer({'bootstrap.servers':os.environ['KAFKA_BOOTSTRAP_SERVERS'],'enable.idempotence':True,'acks':'all','message.timeout.ms':6000})
results=[]
value=uuid.uuid4().hex
p.produce(os.environ['KAFKA_TELEMETRY_TOPIC'],key='cluster-probe',value=value.encode(),partition=PARTITION,on_delivery=lambda e,m:results.append((e,m)))
p.flush(12)
assert len(results)==1, 'delivery callback missing'
assert (results[0][0] is None)==SUCCESS, str(results[0][0])
if results[0][0] is None: print(json.dumps({'offset':results[0][1].offset(),'value':value}))
'''.replace('PARTITION', str(partition)).replace('SUCCESS', str(should_succeed))
    output = compose('exec', '-T', 'simulator', 'python', '-c', code, timeout=30)
    return json.loads(output) if should_succeed else None


def read_committed_probe(record):
    code = """import os,time,uuid
from confluent_kafka import Consumer,TopicPartition
c=Consumer({'bootstrap.servers':os.environ['KAFKA_BOOTSTRAP_SERVERS'],'group.id':'failover-'+uuid.uuid4().hex,'enable.auto.commit':False})
c.assign([TopicPartition(os.environ['KAFKA_TELEMETRY_TOPIC'],0,OFFSET)])
end=time.monotonic()+20
try:
 while time.monotonic()<end:
  m=c.poll(1)
  if m is not None and not m.error():
   assert m.value().decode()==VALUE
   break
 else: raise AssertionError('could not read committed record from promoted leader')
finally: c.close()
""".replace('OFFSET', str(record['offset'])).replace('VALUE', repr(record['value']))
    compose('exec', '-T', 'simulator', 'python', '-c', code, timeout=30)


def test_three_brokers_and_two_replicas():
    cluster = wait_for(lambda: (s if (s := snapshot())['brokers'] == [1, 2, 3] and
                                 all(len(p['isr']) == 2 for p in s['partitions']) else None))
    assert len(cluster['partitions']) == 3
    # Restarts may retain promoted leaders until Kafka's periodic preferred election.
    assert {p['replicas'][0] for p in cluster['partitions']} == {1, 2, 3}
    assert all(p['leader'] in p['isr'] for p in cluster['partitions'])
    assert all(len(set(p['replicas'])) == 2 for p in cluster['partitions'])
    assert set().union(*(set(p['replicas']) for p in cluster['partitions'])) == {1, 2, 3}
    assert controller_leader() in {101, 102, 103}
    for partition in range(3):
        publish_probe(partition, True)


def test_controller_leader_failover():
    previous = controller_leader()
    service = f'controller-{previous - 100}'
    try:
        compose('stop', service)
        wait_for(lambda: controller_leader() in ({101, 102, 103} - {previous}))
        publish_probe(0, True)
    finally:
        compose('start', service)
    wait_for(lambda: json.loads(compose('ps', '--format', 'json', service)).get('Health') == 'healthy')


def test_broker_failover_write_pause_and_recovery():
    cluster = snapshot()
    partition = cluster['partitions'][0]
    original = partition['leader']
    service = f'broker-{original}'
    unaffected = next(p['partition'] for p in cluster['partitions'] if original not in p['replicas'])
    record = publish_probe(0, True)
    try:
        compose('stop', service)
        wait_for(lambda: (p := snapshot()['partitions'][0])['leader'] in set(partition['replicas']) - {original}
                 and len(p['isr']) == 1)
        read_committed_probe(record)
        # Leader election succeeds, but ISR=1 prevents an acknowledged write with min ISR=2.
        publish_probe(0, False)
        publish_probe(unaffected, True)
    finally:
        compose('start', service)
    wait_for(lambda: all(len(p['isr']) == 2 for p in snapshot()['partitions']))
    publish_probe(0, True)
