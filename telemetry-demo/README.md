# Group 28 Sproj Field Service — Telemetry Demo

A local industrial telemetry pipeline for the initial SProj engineering deliverable. Thirty stateful synthetic machines publish into Kafka; two independent Spark Structured Streaming queries archive raw messages and maintain deterministic fault incidents in PostgreSQL. No web server, dashboard, cloud resources, or maintenance workflows are included. All ranges, codes and limits are invented demonstration values, not industrial safety guidance.

```mermaid
flowchart TD
  S[Python asyncio simulator: 10 generators, 10 pumps, 10 compressors] -->|equipment_id key / JSON value| K[Kafka: equipment.telemetry / 3 partitions]
  C[Local CLI / atomic file queue] --> S
  S --> G[Separate JSONL ground truth]
  K --> A[Spark query: telemetry_archive]
  K --> D[Spark query: fault_detection]
  A --> P[Append-only raw Parquet]
  D --> ST[Checkpointed per-equipment state]
  ST --> DB[PostgreSQL: equipment + equipment_faults]
```

## Prerequisites and startup

Docker Desktop with Compose v2, internet access for the first build, and roughly 6–8 GB available Docker memory. The target is an Apple Silicon Mac with 16 GB RAM. No host Python or Java is required to run the demo. From the repository root, first run `cd telemetry-demo`. Run the following commands from that demo directory:

```bash
cp .env.example .env                 # optional; Compose has matching defaults
# Inspect/edit local demo settings before starting.
docker compose up --build -d
docker compose ps
docker compose logs -f simulator spark
```

The first build installs Python packages and resolves Spark connector JARs. Kafka readiness is checked with its actual topic CLI, PostgreSQL with pg_isready, simulator with its refreshed control status, and Spark via a refreshed heartbeat emitted only while both queries are active. The simulator explicitly creates the topic idempotently before it reports healthy. Spark registers the configured fleet before starting its queries. Kafka may buffer telemetry while Spark starts. Application retries supplement Compose ordering.

Four long-running services share Compose's default network. Clients use `kafka:9092` and `postgres:5432`; no host Kafka/PostgreSQL ports are published. The optional Spark UI is bound only to [localhost:4040](http://localhost:4040). Spark uses `local[4]`, a 2 GB driver and three shuffle partitions. Set these and the source batch bound in `.env` for smaller machines.

## Versions and compatibility

| Component | Pin |
|---|---|
| Python image | python:3.11.11-slim-bookworm |
| Java | OpenJDK 17, Bookworm repository |
| Kafka official JVM image | apache/kafka:3.9.1 |
| PySpark / Scala connector | 3.5.6 / org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6 |
| PostgreSQL image | postgres:16.8-bookworm |
| NumPy / Pandas / PyArrow | 1.26.4 / 2.2.3 / 12.0.1 |
| confluent-kafka / Pydantic / psycopg | 2.8.2 / 2.10.6 / 3.2.6 |
| PyYAML / pytest | 6.0.2 / 8.3.5 |

All three base image manifests were checked for native linux/arm64 availability. The Spark image installs Java 17 and PySpark on the ARM64 Python base rather than relying on an ambiguous Spark image Python version. PyArrow 12 and NumPy 1.26 avoid Arrow 12's incompatibility with NumPy 2 and follow [Spark 3.5.6 dependency constraints](https://spark.apache.org/docs/3.5.6/api/python/getting_started/install.html). The [checkpointed pandas state API](https://spark.apache.org/docs/3.5.6/api/python/reference/pyspark.sql/api/pyspark.sql.GroupedData.applyInPandasWithState.html) supports this local deployment. No baseline version changes were required. Python packages and container tags are pinned; Debian Java security patch packages follow the Bookworm repository at build time.

## Configuration and telemetry contract

`config/equipment.yaml` is the shared fleet and sensor source of truth. Counts, prefixes, names, healthy ranges, initial values, targets, noise, response rates, units and physical bounds are configurable. IDs default to GEN-001…010, PUMP-001…010 and COMP-001…010. Each machine uses its own SHA256-derived NumPy seed. Previous readings drive the next readings, with temperature/load, pressure/flow and current/temperature relationships. Fuel declines during operation. Healthy ranges stabilize normal sensor noise; faulty readings are constrained only by physical bounds.

`config/simulation.yaml` defines simulator-only scenarios; `config/detection_rules.yaml` defines detector rules. Spark never reads the active controls or ground-truth log. `.env` sets deployment connections, sampling, seeds, Spark resources, triggers and storage paths. Configuration errors fail startup explicitly. Scenario names can be listed in simulation.yaml. For scheduled scenarios set `SIMULATION_SCHEDULE_ENABLED=true` and edit `config/demo_scenarios.yaml`; delays are measured from simulator startup. One scenario per machine is allowed. Changes to YAML require restarting the affected application; runtime controls do not.

Every UTF-8 JSON event has exactly this envelope:

```json
{"schema_version":1,"event_id":"c4e06f71-4014-4ab4-9502-06a94149f739","equipment_id":"GEN-001","equipment_type":"generator","timestamp":"2026-12-01T10:00:01Z","readings":{"engine_temperature":78.4,"oil_pressure":42.0,"rpm":1500.0,"load_percent":72.0,"fuel_level_percent":83.5},"error_code":null}
```

| Type | Required numeric readings (canonical units) |
|---|---|
| generator | engine_temperature (C), oil_pressure (psi), rpm, load_percent (%), fuel_level_percent (%) |
| pump | motor_temperature (C), vibration (mm/s RMS), flow_rate (L/min), inlet_pressure (bar), outlet_pressure (bar) |
| compressor | discharge_temperature (C), discharge_pressure (bar), motor_current (A), vibration (mm/s RMS), rpm |

Events require UUIDs, UTC aware timestamps, registered matching types, a matching Kafka key, all and only the expected sensors, finite numbers, nonnegative physical measurements and percentages <=100. Numeric strings and booleans are rejected. Valid abnormal readings remain accepted. Unsupported error codes are logged. There are no hidden scenario labels in telemetry. At one second per machine the nominal rate is 30/s (108,000/hour); delivery backpressure can reduce this rate.

## Kafka and streaming behavior

A single KRaft combined broker/controller runs without ZooKeeper. Topic `equipment.telemetry` has exactly three partitions, replication/minimum ISR 1, delete cleanup and seven-day retention. Automatic topic creation is disabled. The shared confluent producer uses equipment_id keys, idempotence and acks=all; partition choices are not hardcoded. Do not change partition count mid-demo.

Each machine awaits delivery before generating its next event. A shared bounded producer queue and at most one pending payload per machine prevent unbounded buffering. Failed deliveries retry identical payloads and UUIDs; callbacks are polled and shutdown flush reports undelivered messages. An abrupt crash can lose unpublished data; there is no durable outbox. Application retries after ambiguous delivery can still create logical duplicate Kafka records.

Spark reads Kafka directly using its native connector, earliest on first startup and checkpoint offsets thereafter, failOnDataLoss=true. There are no manual offset commits or forced consumer group IDs. The archive query uses a native append Parquet sink (Snappy, default 30-second trigger). The detection query parses an explicit Spark schema then strictly validates original JSON in grouped worker processing, protecting against Spark's coercion of strings to numbers. Rejections are logged with partition/offset and remain in the archive.

The detector uses applyInPandasWithState, keyed by equipment identity, with checkpointed JSON state. It collects Arrow chunks for each bounded micro-batch equipment group, sorts by Kafka partition/offset, then ignores non-newer event timestamps. Each rule maintains pending abnormal start, active incident ID and consecutive recovery count. Default maximum observation gap is twice the sampling interval: a gap resets pending abnormality/recovery, never resolves an active fault. Duration uses observed event time, not wall-clock processing time; checkpointed backlog can satisfy it after a restart.

## How the simulator creates a topic in Kafka

The Kafka server runs the official Kafka image. Docker Compose configures its broker/controller roles, listeners and persistent log directory. Kafka never loads or executes the simulator's Python source files.

In `simulator/producer.py`, `NewTopic(...)` constructs a local description of the desired topic. `AdminClient({'bootstrap.servers': 'kafka:9092'})` establishes access to the cluster, and `admin.create_topics(...)` sends a Kafka `CreateTopics` administration request over the network. Kafka's controller manages the metadata change; the broker creates the partition logs and stores received messages. The simulator waits on the returned futures and verifies that the topic has three partitions before publishing. Later `Producer.produce(...)` calls send telemetry records through a separate operation in the Kafka protocol.

```text
simulator container                         Kafka container
NewTopic(name, partitions=3)                 Broker + KRaft controller
          |                                            ^
AdminClient.create_topics(...) --- Kafka protocol ------|
Producer.produce(key, value) ----- Kafka protocol ------|
```

This is explicit administrative creation, even though it runs in the same process as the producer. `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false` disables Kafka's implicit topic creation; it does not disable authorized explicit administration requests. Stopping the simulator leaves the topic and its retained messages in Kafka's persistent volume. Restarting the simulator accepts an existing topic and validates its partition count. It does not reconcile changed retention/configuration values on an existing topic: editing the creation arguments is not a migration.

Kafka supports creation through both its [administration CLI](https://kafka.apache.org/39/operations/basic-kafka-operations/) and client APIs. The [Python AdminClient reference](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html) and [Kafka protocol specification](https://kafka.apache.org/39/design/protocol/) describe the request and response mechanism. Topic creation does not depend on the operating-system location of the client; it depends on network connectivity and the applicable Kafka permissions.

For this four-container local demo, application-startup provisioning keeps setup reproducible and small. For a shared deployment, our recommendation is to move topic provisioning into a reviewed deployment/admin step and let the runtime producer validate the existing topic. This separates topic lifecycle changes and creation permissions from telemetry publication. Supported declarative examples include [Confluent's Terraform provider](https://docs.confluent.io/cloud/current/clusters/terraform-provider.html) for Confluent Cloud and [Strimzi's Topic Operator](https://strimzi.io/docs/operators/latest/full/deploying.html) for Kubernetes. These are examples for future architectural comparison, not additional infrastructure in this demo. Kafka's [ACL documentation](https://kafka.apache.org/39/security/authorization-and-acls/) distinguishes administrative creation from publishing permissions.

## Fault rules and lifecycle

| Equipment | Error-code rule | Immediate threshold | Sustained 60 seconds |
|---|---|---|---|
| generator | E104 → COOLING_SYSTEM_FAULT (HIGH) | engine_temperature >90 → ENGINE_OVERHEATING (HIGH) | oil_pressure <25 → SUSTAINED_LOW_OIL_PRESSURE (HIGH) |
| pump | P201 → MOTOR_FAULT (HIGH) | vibration >7 → EXCESSIVE_VIBRATION (HIGH) | flow_rate <120 → SUSTAINED_LOW_FLOW (MEDIUM) |
| compressor | C301 → COMPRESSOR_OVERLOAD (HIGH) | discharge_temperature >100 → HIGH_DISCHARGE_TEMPERATURE (HIGH) | discharge_pressure <5 → SUSTAINED_LOW_DISCHARGE_PRESSURE (MEDIUM) |

One OPEN incident per equipment/fault type; distinct faults can coexist. First qualifying event opens a deterministic UUID5 from equipment/type/triggering UUID. Further abnormal events advance last_seen_at and evidence without changing detected_at. Three consecutive non-abnormal readings resolve an incident. A later recurrence gets a new incident ID. Telemetry recovery is not proof of maintenance or physical repair.

Evidence stores event UUID, sensor/value/unit/operator/threshold or error code, Kafka topic/partition/offset, and sustained start/duration/required duration. PostgreSQL has only two application tables:

- `equipment`: primary-key equipment_id, constrained equipment_type, equipment_name, created_at. Idempotently seeded from the fleet.
- `equipment_faults`: UUID primary key, equipment FK, fault_type, constrained detection_method/severity/status, detected_at, last_seen_at, resolved_at, JSONB evidence, source_partition, last_source_offset. Lifecycle checks and a partial unique index enforce consistency; equipment and status/time indexes support inspection. Full DDL: `database/init.sql`.

The foreachBatch sink consumes every output and uses one transaction per micro-batch. It writes ordered lifecycle changes, guards replay by fault ID and partition/offset, and prevents resolved incidents being reopened by replay. The replay check precedes insertion, so old opening events cannot conflict with newer recurrences. Persistence errors roll back the batch and fail the query. The container then restarts and replays from its checkpoint. The unique-open constraint fails conflicting histories explicitly rather than silently merging incidents. This is checkpoint replay plus an idempotent sink, not an unconditional end-to-end exactly-once guarantee.

## Runtime fault controls and ground truth

```bash
docker compose exec simulator python -m simulator.control inject --equipment GEN-001 --scenario cooling_fault
docker compose exec simulator python -m simulator.control inject --equipment PUMP-001 --scenario excessive_vibration
docker compose exec simulator python -m simulator.control inject --equipment COMP-001 --scenario low_discharge_pressure --duration 90
docker compose exec simulator python -m simulator.control inject --equipment GEN-002 --scenario temporary_low_oil_pressure --duration 10
docker compose exec simulator python -m simulator.control inject --equipment GEN-003 --scenario degradation_generator
docker compose exec simulator python -m simulator.control inject --equipment GEN-004 --scenario malformed_generator --duration 3
docker compose exec simulator python -m simulator.control status
docker compose exec simulator python -m simulator.control clear --equipment GEN-001
```

Additional scenarios: motor_fault, overload, overheating, high_discharge_temperature, low_oil_pressure, low_flow, temporary_low_flow, temporary_low_discharge_pressure, degradation_pump, degradation_compressor, malformed_pump and malformed_compressor. Clear returns to ordinary targets; sensor recovery is gradual. Temporary low readings use a fast onset and ten-second default duration and remain too brief for the sixty-second rule even during gradual recovery.

Commands use atomic rename into `data/control/pending`; the simulator processes commands serially and writes success/error acknowledgements into `data/control/ack` before deleting commands. The printed UUID names the acknowledgement file. Control failures do not terminate the simulator. A process crash between applying a command and writing its acknowledgement can replay that command; this lightweight filesystem queue is not a transactional message bus. Applied scenarios are in-memory and reset after simulator restart. The append-only `data/ground_truth/YYYY-MM-DD.jsonl` log records separate starts/ends, scenario UUID, equipment/type, expected fault/category and expected detection. Abrupt simulator termination may leave a start without an end; inspect logs accordingly.

## Inspecting the pipeline

```bash
# Topic and partition checks
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic equipment.telemetry
# Sample keys, partitions and values (bounded)
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic equipment.telemetry --from-beginning --max-messages 6 --property print.key=true --property print.partition=true --property print.offset=true
# Raw archive: metadata plus original binary payloads, including malformed messages
find data/telemetry -name '*.parquet' | head
docker compose exec spark python -m stream_processor.inspect_archive --equipment GEN-001 --limit 5
docker compose exec spark python -m stream_processor.inspect_archive --type pump --limit 5
docker compose exec spark python -m stream_processor.inspect_archive --malformed --limit 5
# Interactive SQL; defaults shown, or use your .env values
docker compose exec postgres psql -U telemetry -d telemetry_db
```

```sql
SELECT equipment_type, count(*) FROM equipment GROUP BY equipment_type;
SELECT equipment_id,fault_type,detection_method,status,detected_at,last_seen_at,resolved_at,evidence
FROM equipment_faults ORDER BY detected_at DESC;
```

Archive columns: kafka_topic, kafka_partition, kafka_offset, kafka_timestamp, binary kafka_key, original binary raw_payload, archived_at, best-effort equipment_id/type and event_timestamp. Files live under `data/telemetry/equipment_type={generator,pump,compressor,unknown}`; `_spark_metadata` is preserved alongside them. Unparseable/unsupported types use unknown. Inspect with Spark's file metadata so only committed files are read. The malformed inspection option identifies invalid JSON envelopes; all semantic validation rejections remain inspectable through original payloads and detector logs.

## Reproducible demonstration and tests

Start normally, check `docker compose ps`, observe normal publication summaries and run `scripts/verify.sh`. Allow up to a minute for the first archive output. Inject cooling_fault on GEN-001 and excessive_vibration on PUMP-001; observe ERROR_CODE and THRESHOLD incidents. Inject low_discharge_pressure on COMP-001 and observe no immediate sustained incident, then one after at least sixty observed abnormal seconds. Inject temporary_low_oil_pressure on GEN-002 and confirm no sustained incident. Leave faults active and compare last_seen_at over successive queries; the incident count stays one. Clear each scenario and wait for three healthy readings after sensors recover. Reinject a resolved fault and observe a separate retained incident. Restart Spark while another sustained sequence is pending; the sequence must survive and consume backlog. Compare PostgreSQL evidence against the separate JSONL ground truth.

`scripts/demo.sh` automates injection, temporary abnormality, Spark restart at twenty seconds and automatic clearing at 105 seconds; run inspection in another terminal. It does not reset existing state. `scripts/verify.sh` prints topics, equipment counts, incidents and archive files.

```bash
# Unit tests in the built runtime image
docker compose run --rm --no-deps spark python -m pytest tests/unit -q
# Or on host Python 3.11
python3.11 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python -m pytest tests/unit -q
# Full real Kafka/Spark/PostgreSQL scenario test; fresh demo state required
RUN_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_deployment.py -v -s
# Actual PostgreSQL replay, uniqueness and rollback assertions (leaves no test data)
docker compose exec -e RUN_DATABASE_TESTS=1 spark python -m pytest tests/integration/test_postgres.py -v
```

The full integration test requires several minutes. It checks all partitions and keyed routing, both queries, normal flow, faults, evidence, deduplication, recurrence, temporary conditions, malformed archival, pending state across a Spark restart container recreation with persistent storage, and PostgreSQL outage/replay. It uses bounded polling. Run it on a fresh idle demo; intentionally injected faults from another terminal invalidate its normal-flow assumptions. Unit tests exercise all nine rules, validation, deterministic IDs, state serialization, stale/duplicate timestamps, gaps, isolated machines, ground truth and healthy telemetry.

## Persistence, recovery and shutdown

| State | Storage |
|---|---|
| Kafka log | named volume kafka_data at /var/lib/kafka/data |
| PostgreSQL | named volume postgres_data at /var/lib/postgresql/data |
| Parquet archive | ./data/telemetry → /data/telemetry |
| Independent checkpoints | ./data/checkpoints → /checkpoints (archive/, detection/) |
| Ground truth / control queue | ./data/ground_truth and ./data/control |

If changing an in-container storage path, update its Compose mount as well. Bind directories are created by Compose and must be writable. Linux deployments may need ownership adjustments; the initial local demo images use root for application writes. Mount configuration read-only. Checkpoints and _spark_metadata must travel with the archive. Ordinary startup/shutdown never deletes data.

```bash
docker compose restart spark       # keeps pending detection and source progress
docker compose restart kafka       # broker unavailable briefly; data persists
docker compose restart postgres    # failed sink batch replays after recovery
docker compose stop                # safe pause
docker compose down                # remove containers/network, retain state
docker compose up -d               # resume
# DESTRUCTIVE, explicit opt-in: all demo state is lost
scripts/reset_demo.sh --yes-delete-demo-data
```

Do not delete checkpoints to "fix" an ordinary restart. Changes to state schema, fleet semantics, rules, source partitioning, subscriptions or output paths can require a deliberate migration or development reset. Kafka retention can expire unavailable backlog; failOnDataLoss=true reports that condition rather than hiding it. PostgreSQL and Spark checkpoints must be restored consistently; independently restoring an old database or deleting checkpoints is not supported reconciliation.

## Limits and future mapping

Single broker, local Spark and one PostgreSQL server provide no high availability. Both queries share an application process: failure/restart can interrupt both even though their source progress, sinks and checkpoints are independent. No late-event reconciliation, missing-device fault detection, producer outbox, file compaction, production auth/TLS or full observability platform is provided. Checkpointed state grows with registered machines, not total events; no idle state timeout is used because absence cannot resolve a fault. Historical statistics can be queried on demand; no telemetry or aggregates are duplicated into PostgreSQL.

The component boundaries allow future simulator→real devices/Container Apps, Kafka→Event Hubs Kafka endpoint, Spark→Databricks, PostgreSQL→Azure Database for PostgreSQL and Parquet/checkpoints→ADLS Gen2. Such migration still requires authentication, network, storage and deployment work. This deliverable ends at fault persistence; Jira, Power BI, ML, work orders and technician dispatch remain outside scope.

See `VERIFICATION.md` for the actual execution results from implementation.
