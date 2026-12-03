import json
from datetime import datetime, timezone, timedelta
from uuid import uuid4
import pytest
from common.config import fleet, rules, simulation
from simulator.equipment import Machine
from common.telemetry import validate_event
from simulator.main import Controller
from stream_processor.detection.lifecycle import evaluate


@pytest.fixture
def equipment():
    return fleet()


def machine(equipment, kind='generator', identity='GEN-001'):
    return Machine(identity, kind, equipment.types[kind], 42)


def event_at(machine, second, **updates):
    event = machine.step(1)
    return event.model_copy(update=dict(timestamp=datetime(2026, 1, 1, tzinfo=timezone.utc)+timedelta(seconds=second), **updates))


def run(event, state, offset=0):
    return evaluate(event, state, rules().rules, dict(kafka_topic='equipment.telemetry', kafka_partition=0, kafka_offset=offset), 2)


@pytest.mark.parametrize('kind,identity', [('generator','GEN-001'),('pump','PUMP-001'),('compressor','COMP-001')])
def test_schema_normal_state_reproducibility(equipment, kind, identity):
    first, second = machine(equipment,kind,identity), machine(equipment,kind,identity)
    previous = None
    for _ in range(300):
        a, b = first.step(1), second.step(1)
        assert a.readings == b.readings
        validate_event(a.model_dump_json(), identity, equipment)
        assert a.error_code is None
        for name, value in a.readings.items():
            low, high = first.spec.sensors[name].normal
            assert low <= value <= high
        if previous:
            assert a.readings != previous
        previous = a.readings
    assert not run(a, {})


def test_instance_isolation_and_fault_clear(equipment):
    a,b = machine(equipment),machine(equipment,identity='GEN-002')
    fault = simulation().scenarios['overheating']
    for _ in range(40):
        ea,eb = a.step(1,fault),b.step(1)
    assert ea.readings['engine_temperature'] > 90
    assert eb.readings['engine_temperature'] < 90
    for _ in range(200):
        ea = a.step(1)
    assert ea.readings['engine_temperature'] < 90


@pytest.mark.parametrize('rule', rules().rules)
def test_all_nine_rules(equipment, rule):
    identity = next(k for k,v in equipment.registry().items() if v['equipment_type']==rule.equipment_type)
    m = machine(equipment,rule.equipment_type,identity)
    state, outputs = {}, []
    for second in range(66):
        event = event_at(m,second)
        if rule.method == 'ERROR_CODE':
            event.error_code = rule.code
        else:
            event.readings[rule.sensor] = rule.threshold + (5 if rule.operator == '>' else -1)
        outputs.extend(run(event,state,second))
    assert outputs
    assert len({o['fault_id'] for o in outputs}) == 1
    assert outputs[0]['detection_method'] == rule.method
    if rule.method == 'SUSTAINED':
        assert outputs[0]['evidence']['observed_duration_seconds'] == 60
    for second in range(66,69):
        recovery = run(event_at(m,second),state,second)
    assert recovery[-1]['status'] == 'RESOLVED'


def test_temporary_gap_stale_recurrence(equipment):
    m,state = machine(equipment),{}
    def low(t):
        e = event_at(m,t)
        e.readings['oil_pressure'] = 10
        return e
    for t in range(10):
        assert not run(low(t),state,t)
    run(event_at(m,10),state,10)
    for t in range(11,65):
        assert not run(low(t),state,t)
    assert not run(low(100),state,100) # gap resets sequence
    assert not run(low(99),state,101) # stale
    assert not run(low(100),state,102) # duplicate
    for t in range(101,161):
        out = run(low(t),state,t)
    old = out[0]['fault_id']
    assert not run(event_at(m,170),state,170) # gap does not resolve active fault
    for t in [171,172]:
        out = run(event_at(m,t),state,t)
    assert out[0]['status'] == 'RESOLVED'
    for t in range(173,234):
        out = run(low(t),state,t)
    assert out[0]['fault_id'] != old


def test_parallel_faults_and_state_serialization(equipment):
    m,state = machine(equipment),{}
    e = event_at(m,0,error_code='E104')
    e.readings['engine_temperature']=100
    out=run(e,state)
    assert {o['fault_type'] for o in out} == {'COOLING_SYSTEM_FAULT','ENGINE_OVERHEATING'}
    restored=json.loads(json.dumps(state))
    assert run(e,restored)==[]
    later=e.model_copy(update={'timestamp':e.timestamp+timedelta(seconds=1),'event_id':uuid4()})
    assert {o['fault_id'] for o in run(later,restored,1)}=={o['fault_id'] for o in out}
    assert {o['fault_id'] for o in run(e,{},0)}=={o['fault_id'] for o in out}


@pytest.mark.parametrize('change', ['json','missing','numeric_string','nan','negative','type','unknown','key','uuid','timestamp','error','version'])
def test_invalid(equipment, change):
    e=machine(equipment).step(1).model_dump(mode='json')
    key='GEN-001'
    if change=='json':
        raw='{bad'
    else:
        if change=='missing': del e['readings']['oil_pressure']
        if change=='numeric_string': e['readings']['oil_pressure']='42'
        if change=='nan': e['readings']['oil_pressure']=float('nan')
        if change=='negative': e['readings']['rpm']=-1
        if change=='type': e['equipment_type']='other'
        if change=='unknown': e['equipment_id']=key='GEN-999'
        if change=='key': key='GEN-002'
        if change=='uuid': e['event_id']='invalid'
        if change=='timestamp': e['timestamp']='2026-01-01T00:00:00'
        if change=='error': e['error_code']=123
        if change=='version': e['schema_version']=True
        raw=json.dumps(e)
    with pytest.raises((ValueError,TypeError)):
        validate_event(raw,key,equipment)


def test_abnormal_is_valid(equipment):
    e=machine(equipment).step(1)
    e.readings['engine_temperature']=150
    assert validate_event(e.model_dump_json(),'GEN-001',equipment)


def test_ground_truth_and_commands(equipment,tmp_path,monkeypatch):
    monkeypatch.setenv('GROUND_TRUTH_PATH',str(tmp_path/'truth'))
    monkeypatch.setenv('CONTROL_PATH',str(tmp_path/'control'))
    from simulator.control import submit
    c=Controller(equipment.registry(),simulation())
    identity=submit(dict(action='inject',equipment='GEN-001',scenario='cooling_fault',duration=10))
    c.poll()
    assert c.active['GEN-001']['scenario'].code=='E104'
    assert json.loads((tmp_path/'control'/'ack'/f'{identity}.json').read_text())['success']
    submit(dict(action='clear',equipment='GEN-001'))
    c.poll()
    assert not c.active
    rows=[json.loads(line) for line in next((tmp_path/'truth').glob('*.jsonl')).read_text().splitlines()]
    assert [r['action'] for r in rows]==['start','end']
    assert rows[0]['scenario_id']==rows[1]['scenario_id']


def test_control_rejection_and_ack_once(equipment,tmp_path,monkeypatch):
    monkeypatch.setenv('GROUND_TRUTH_PATH',str(tmp_path/'truth'))
    monkeypatch.setenv('CONTROL_PATH',str(tmp_path/'control'))
    from simulator.control import submit
    c=Controller(equipment.registry(),simulation())
    for command in [dict(action='inject',equipment='GEN-001',scenario='overload'),dict(action='inject',equipment='GEN-001',scenario='cooling_fault',duration=0),dict(action='clear',equipment='GEN-999')]:
        identity=submit(command)
        c.poll()
        assert not json.loads((tmp_path/'control'/'ack'/f'{identity}.json').read_text())['success']
    assert not c.active


def test_pending_recovery_gap_resets(equipment):
    m,state=machine(equipment),{}
    opened=run(event_at(m,0,error_code='E104'),state,0)
    assert opened
    assert not run(event_at(m,1),state,1)
    assert not run(event_at(m,2),state,2)
    assert not run(event_at(m,10),state,3)
    assert not run(event_at(m,11),state,4)
    assert run(event_at(m,12),state,5)[0]['status']=='RESOLVED'


def test_scenarios_are_valid_telemetry(equipment):
    for name,scenario in simulation().scenarios.items():
        kind=scenario.equipment_type
        identity=next(k for k,v in equipment.registry().items() if v['equipment_type']==kind)
        m=machine(equipment,kind,identity)
        for _ in range(20):
            e=m.step(1,scenario)
            validate_event(e.model_dump_json(),identity,equipment)
        if scenario.kind=='error_code':
            assert e.error_code==scenario.code
            assert m.step(1).error_code is None
        if scenario.kind in {'sustained','temporary'}:
            assert e.readings[scenario.sensor]<next(r.threshold for r in rules().rules if r.equipment_type==kind and r.method=='SUSTAINED')


def test_configuration_rejects_inconsistent_rules():
    from common.config import Rule, Sensor
    with pytest.raises(ValueError):
        Rule(equipment_type='pump',fault_type='X',method='SUSTAINED',severity='HIGH',sensor='flow_rate',operator='<',threshold=120)
    with pytest.raises(ValueError):
        Sensor(unit='C',normal=(10,20),initial=30,target=15,response=.1,noise=.1)


def test_resolution_retains_abnormal_evidence(equipment):
    m,state=machine(equipment),{}
    run(event_at(m,0,error_code='E104'),state,0)
    for t in range(1,4):
        output=run(event_at(m,t),state,t)
    assert output[0]['evidence']['error_code']=='E104'
    assert output[0]['evidence']['recovery']['error_code'] is None


@pytest.mark.parametrize('timestamp',[123,'123','2026-01-01'])
def test_timestamp_must_be_iso_string(equipment,timestamp):
    e=machine(equipment).step(1).model_dump(mode='json')
    e['timestamp']=timestamp
    with pytest.raises(ValueError):
        validate_event(json.dumps(e),'GEN-001',equipment)
