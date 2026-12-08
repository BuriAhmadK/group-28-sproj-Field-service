"""Real services only. Run against a fresh, otherwise idle demo deployment."""
import json
import os
from pathlib import Path
import subprocess
import time
import pytest

pytestmark = [pytest.mark.integration, pytest.mark.skipif(os.getenv('RUN_INTEGRATION') != '1', reason='set RUN_INTEGRATION=1 with Compose running')]
ROOT = Path(__file__).resolve().parents[2]


def compose(*args, timeout=60):
    return subprocess.check_output(['docker','compose',*args],cwd=ROOT,text=True,timeout=timeout).strip()


def sql(query):
    return compose('exec','-T','postgres','sh','-c','psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Atc "$1"','sh',query)


def wait_for(check, timeout=120):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        try:
            result=check()
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            result=False
        if result:
            return result
        time.sleep(2)
    raise AssertionError(f'timed out after {timeout}s')


def inject(equipment,scenario,duration=None):
    args=['exec','-T','simulator','python','-m','simulator.control','inject','--equipment',equipment,'--scenario',scenario]
    if duration:
        args+=['--duration',str(duration)]
    return compose(*args)


def clear(equipment):
    compose('exec','-T','simulator','python','-m','simulator.control','clear','--equipment',equipment)


def count(equipment,fault,status='OPEN'):
    return int(sql(f"SELECT count(*) FROM equipment_faults WHERE equipment_id='{equipment}' AND fault_type='{fault}' AND status='{status}'"))


def test_complete_demo():
    wait_for(lambda: sql('SELECT count(*) FROM equipment')=='30')
    wait_for(lambda: list((ROOT/'data/telemetry').rglob('*.parquet')))
    wait_for(lambda: (ROOT/'data/checkpoints/detection/state').exists())
    assert sql("SELECT count(*) FROM equipment_faults WHERE status='OPEN'")=='0'
    # Native consumer confirms actual keyed traffic on all partitions.
    probe = '''import json
from confluent_kafka import Consumer
c=Consumer({'bootstrap.servers':'broker-1:9092,broker-2:9092,broker-3:9092','group.id':'integration-'+__import__('uuid').uuid4().hex,'auto.offset.reset':'earliest','enable.auto.commit':False})
c.subscribe(['equipment.telemetry']); keys={}; partitions=set(); end=__import__('time').monotonic()+30
while __import__('time').monotonic()<end:
 m=c.poll(1)
 if m is None or m.error(): continue
 key=m.key().decode(); e=json.loads(m.value()); assert key==e['equipment_id']
 assert key not in keys or keys[key]==m.partition()
 keys[key]=m.partition(); partitions.add(m.partition())
 if len(keys)==30 and len(partitions)==3: break
c.close(); assert len(keys)==30 and len(partitions)==3
'''
    compose('exec','-T','simulator','python','-c',probe)
    inject('GEN-001','cooling_fault')
    wait_for(lambda: count('GEN-001','COOLING_SYSTEM_FAULT')==1)
    original=sql("SELECT fault_id||'|'||detected_at||'|'||last_seen_at FROM equipment_faults WHERE equipment_id='GEN-001' AND status='OPEN'")
    wait_for(lambda: sql("SELECT fault_id||'|'||detected_at||'|'||last_seen_at FROM equipment_faults WHERE equipment_id='GEN-001' AND status='OPEN'")!=original)
    assert count('GEN-001','COOLING_SYSTEM_FAULT')==1
    clear('GEN-001')
    wait_for(lambda: count('GEN-001','COOLING_SYSTEM_FAULT','RESOLVED')>=1)
    inject('GEN-001','cooling_fault')
    wait_for(lambda: count('GEN-001','COOLING_SYSTEM_FAULT')==1)
    assert sql("SELECT count(DISTINCT fault_id) FROM equipment_faults WHERE equipment_id='GEN-001' AND fault_type='COOLING_SYSTEM_FAULT'")=='2'
    clear('GEN-001')
    inject('PUMP-001','excessive_vibration')
    wait_for(lambda: count('PUMP-001','EXCESSIVE_VIBRATION')==1)
    assert sql("SELECT detection_method FROM equipment_faults WHERE equipment_id='PUMP-001' AND status='OPEN'")=='THRESHOLD'
    assert sql("SELECT evidence ? 'threshold' FROM equipment_faults WHERE equipment_id='PUMP-001' AND status='OPEN'")=='t'
    clear('PUMP-001')
    inject('GEN-002','temporary_low_oil_pressure',10)
    inject('GEN-003','malformed_generator',3)
    inject('COMP-001','low_discharge_pressure')
    time.sleep(15)
    assert count('COMP-001','SUSTAINED_LOW_DISCHARGE_PRESSURE')==0
    compose('restart','spark')
    wait_for(lambda: count('COMP-001','SUSTAINED_LOW_DISCHARGE_PRESSURE')==1,150)
    duration=float(sql("SELECT (evidence->>'observed_duration_seconds')::float FROM equipment_faults WHERE equipment_id='COMP-001' AND status='OPEN'"))
    assert duration>=60
    assert count('GEN-002','SUSTAINED_LOW_OIL_PRESSURE')==0
    wait_for(lambda: list((ROOT/'data/telemetry/equipment_type=unknown').glob('*.parquet')))
    clear('COMP-001')
    wait_for(lambda: count('COMP-001','SUSTAINED_LOW_DISCHARGE_PRESSURE','RESOLVED')==1)
    wait_for(lambda: sql("SELECT count(*) FROM equipment_faults WHERE status='OPEN'")=='0')
    files={p.relative_to(ROOT) for p in (ROOT/'data/telemetry').rglob('*.parquet')}
    rows=sql('SELECT count(*) FROM equipment_faults')
    compose('up','-d','--force-recreate',timeout=180)
    wait_for(lambda: sql('SELECT count(*) FROM equipment')=='30')
    assert sql('SELECT count(*) FROM equipment_faults')==rows
    assert all((ROOT/p).exists() for p in files)
    wait_for(lambda: 'telemetry_archive' in compose('logs','--tail','200','spark'),120)
    assert (ROOT/'data/checkpoints/detection/state').exists()


def test_postgres_interruption_replays_failed_batch():
    inject('GEN-004','cooling_fault')
    wait_for(lambda: count('GEN-004','COOLING_SYSTEM_FAULT')==1)
    original=sql("SELECT last_source_offset FROM equipment_faults WHERE equipment_id='GEN-004' AND status='OPEN'")
    try:
        compose('stop','postgres')
        wait_for(lambda: 'rolled back' in compose('logs','--tail','2000','spark'),90)
    finally:
        compose('start','postgres')
    wait_for(lambda: sql("SELECT last_source_offset FROM equipment_faults WHERE equipment_id='GEN-004' AND status='OPEN'") not in ('',original),180)
    assert count('GEN-004','COOLING_SYSTEM_FAULT')==1
    clear('GEN-004')
    wait_for(lambda: count('GEN-004','COOLING_SYSTEM_FAULT','RESOLVED')>=1)


def test_restored_sustained_start_matches_injection():
    """Prove restart retained the original pending start, rather than restarting its clock."""
    from datetime import datetime
    starts=[]
    for path in (ROOT/'data/ground_truth').glob('*.jsonl'):
        for line in path.read_text().splitlines():
            row=json.loads(line)
            if row['action']=='start' and row['equipment_id']=='COMP-001' and row['scenario']=='low_discharge_pressure':
                starts.append(datetime.fromisoformat(row['started_at']))
    assert starts, 'run the complete demo test first'
    began=datetime.fromisoformat(sql("SELECT evidence->>'abnormal_started_at' FROM equipment_faults WHERE equipment_id='COMP-001' AND fault_type='SUSTAINED_LOW_DISCHARGE_PRESSURE' ORDER BY detected_at DESC LIMIT 1"))
    assert 0 <= (began-max(starts)).total_seconds() < 5
