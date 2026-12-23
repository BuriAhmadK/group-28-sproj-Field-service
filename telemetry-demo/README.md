# Group 28 Sproj Field Service — Telemetry Demo

A local industrial telemetry pipeline for the initial SProj engineering deliverable. Thirty stateful synthetic machines publish into Kafka; three Spark Structured Streaming queries preserve bronze raw messages, build silver validated detail and gold reporting data, and maintain operational fault incidents. An optional local Python worker creates and tracks maintenance tickets in Jira Cloud. All ranges, codes and limits are invented demonstration values, not industrial safety guidance.

```mermaid
flowchart TD
  S[Python asyncio simulator: 10 generators, 10 pumps, 10 compressors] -->|equipment_id key / JSON value| K[Kafka: 3 brokers / 3 partitions / 2 copies each]
  C[Local CLI / atomic file queue] --> S
  S --> G[Separate JSONL ground truth]
  Q[3 dedicated KRaft controllers] -. metadata coordination .-> K
  I[One-shot topic provisioning] --> K
  K --> A[Spark query: telemetry_archive]
  K --> D[Spark query: fault_detection]
  A --> P[Bronze: append-only raw Parquet]
  P --> V[Silver query: validate and deduplicate]
  V --> SD[PostgreSQL silver: events, numeric readings, quarantine, latest state]
  SD --> GD[PostgreSQL gold: minute statistics and reporting views]
  D --> ST[Checkpointed per-equipment state]
  ST --> DB[PostgreSQL: equipment, incidents and transition history]
  DB -->|same transaction| O[PostgreSQL: Jira outbox and incident links]
  O --> W[Jira worker]
  W <-->|HTTPS REST API| J[Jira Cloud: technician workflow]
  W --> M[PostgreSQL: Jira ticket status]
  M --> GD
  DB --> GD
```

## Start with the architecture

Read [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the code structure, naming
philosophy, data contracts, storage decisions, replay guarantees and extension
points. `stream_processor/main.py` starts three ongoing jobs:

- `bronze/archive_raw_telemetry.py`: Kafka → original Parquet files.
- `detection/detect_faults.py`: an independent Kafka read → live fault incidents.
- `silver/process_archived_telemetry.py`: new Parquet files → validated readings
  and gold minute summaries. This job does not read Kafka or generate incidents.

`read_kafka_telemetry.py` is where Kafka sources are defined. `save_validated_telemetry.py`
and `save_fault_incidents.py` contain their respective PostgreSQL writes.
`gold/minute_summaries.py` keeps its existing name; the [gold dataset index](stream_processor/gold/README.md)
points to incident and other reporting views implemented in SQL. PostgreSQL schema changes
live in ordered, checksummed `database/migrations/` files.

Gold includes incident facts, daily fault counts, current fleet status and data
quality, as well as persisted minute statistics. Example queries are in
[database/report_examples.sql](database/report_examples.sql). Jira status is available
in the gold maintenance views; Power BI is a future consumer of those datasets.

## Prerequisites and startup

Docker Desktop with Compose v2, internet access for the first build, and roughly 8 GB available Docker memory. The target is an Apple Silicon Mac with 16 GB RAM. No host Python or Java is required to run the demo. From the repository root, first run `cd telemetry-demo`. Run the following commands from that demo directory:

```bash
test -f .env || cp .env.example .env # optional; preserve existing credentials
# Inspect/edit local demo settings before starting.
docker compose up --build -d
docker compose ps
docker compose logs -f simulator spark
```

The first build installs Python packages and resolves Spark connector JARs. Kafka readiness is checked with its actual topic CLI, PostgreSQL with pg_isready, simulator with its refreshed control status, and Spark via a refreshed heartbeat emitted only while all three queries are active. Controller health checks inspect the metadata quorum. This branch starts from fresh demo state after replacing the old single-node deployment; old checkpoints must not be attached to a newly initialized Kafka cluster. After all three brokers are healthy, the finite `kafka-init` job provisions and validates the topic. It exits successfully before simulator/Spark startup. The simulator validates the topic before it reports healthy. Spark applies pending SQL migrations and registers the fleet/configuration before starting its queries. Existing database volumes are upgraded without an automatic reset. Kafka may buffer telemetry while Spark starts. Application retries supplement Compose ordering.

Nine core long-running services share Compose's default network: `controller-1` through `controller-3`, `broker-1` through `broker-3`, simulator, Spark and PostgreSQL. The optional `jira-worker` is a tenth running service when enabled and exits successfully when disabled. The finite `kafka-init` initialization job also normally shows `Exited (0)`. It reuses the simulator image; only the simulator service builds that image. Clients bootstrap through `broker-1:9092,broker-2:9092,broker-3:9092` and connect to `postgres:5432`; no host Kafka/PostgreSQL ports are published. The optional Spark UI is bound only to [localhost:4040](http://localhost:4040). Spark uses `local[4]`, a 2 GB driver and three shuffle partitions. Set these and the source batch bound in `.env` for smaller machines.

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

Three broker-only processes and three controller-only processes run without ZooKeeper, all using the pinned official Kafka JVM image. Controllers have unique node IDs 101–103 and listen on `CONTROLLER://:9093`; brokers have IDs 1–3 and listen on `BROKER://:9092`. Every node shares one cluster ID and the static voter list `101@controller-1:9093,102@controller-2:9093,103@controller-3:9093`. Each node has its own named data volume. YAML anchors keep shared Kafka settings in one place.

Controllers replicate cluster metadata using a three-voter KRaft quorum; two voters are sufficient for quorum. Broker/controller communication coordinates topic metadata and leadership. Broker-to-broker traffic replicates telemetry records. Brokers advertise individually reachable addresses, such as `BROKER://broker-2:9092`. Clients discover partition leaders from broker metadata and send/fetch records directly; controllers do not carry the normal telemetry data path. Only brokers appear in client bootstrap lists. See [Kafka listener configuration](https://kafka.apache.org/39/security/listener-configuration/).

Topic `equipment.telemetry` has three partitions and replication factor **2**: each partition has one leader copy and one follower copy on another broker. Kafka distributes replica assignments across the three brokers; IDs are not hardcoded into the publisher. After restarts, active leaders can temporarily differ from the balanced preferred assignments until Kafka performs its preferred-leader rebalance. `min.insync.replicas=2` and producer `acks=all` require both copies to be synchronized for acknowledged writes. If one copy is unavailable, leadership can fail over and reads can continue, but writes to affected partitions pause/fail until both replicas synchronize. Unaffected partitions can still accept writes. This is the selected durability/availability tradeoff, not a promise of uninterrupted writes during any single-broker outage.

Kafka's consumer-offset and transaction-state topics also use replication factor 2; their partition counts are reduced to three for this local demo. The transaction-state minimum ISR is 2. These internal topics are distinct from the application topic and KRaft metadata log. Broker heaps are capped at 384 MB and controller heaps at 256 MB; Spark keeps its configurable 2 GB driver. These containers share one physical Mac, so replication demonstrates process failure recovery rather than protection from host failure.

The application topic retains delete cleanup and seven-day retention. Automatic topic creation is disabled. The producer uses equipment_id keys, explicit `consistent_random` partitioning, idempotence and acks=all. Do not change partition count mid-demo.

Each machine awaits delivery before generating its next event. A shared bounded producer queue and at most one pending payload per machine prevent unbounded buffering. Failed deliveries retry identical payloads and UUIDs; callbacks are polled and shutdown flush reports undelivered messages. An abrupt crash can lose unpublished data; there is no durable outbox. Application retries after ambiguous delivery can still create logical duplicate Kafka records.

Spark reads Kafka directly using its native connector, earliest on first startup and checkpoint offsets thereafter, failOnDataLoss=true. There are no manual offset commits or forced consumer group IDs. The bronze archive query uses a native append Parquet sink (Snappy, default 30-second trigger). A third query reads committed archive files (default 10-second trigger, 12 files/batch) to validate/deduplicate silver events, persist numeric sensor readings, quarantine rejections and increment gold minute statistics in one database transaction. Its initial run backfills the existing bronze archive. Detailed semantics are in docs/ARCHITECTURE.md. The detection query parses an explicit Spark schema then strictly validates original JSON in grouped worker processing, protecting against Spark's coercion of strings to numbers. Rejections are logged with partition/offset and remain in the archive.

The detector uses applyInPandasWithState, keyed by equipment identity, with checkpointed JSON state. It collects Arrow chunks for each bounded micro-batch equipment group, sorts by Kafka partition/offset, then ignores non-newer event timestamps. Each rule maintains pending abnormal start, active incident ID and consecutive recovery count. Default maximum observation gap is twice the sampling interval: a gap resets pending abnormality/recovery, never resolves an active fault. Duration uses observed event time, not wall-clock processing time; checkpointed backlog can satisfy it after a restart.

## Separate topic provisioning

`config/kafka_topics.yaml` is the desired topic definition. The one-shot `kafka-init` service runs `python -m infrastructure.provision_topics` after all brokers report healthy. It checks three registered brokers, requests topic creation through Kafka's Admin API, waits for all replicas to synchronize, and validates the actual partition count, replica count, retention, cleanup policy and minimum ISR. Existing matching topics are accepted idempotently. Drift fails startup explicitly; the job does not silently delete topics, change partition counts or reassign replicas. For intentional changes, use reviewed administrative operations, or reset this disposable demo explicitly.

```text
config/kafka_topics.yaml
          |
kafka-init: AdminClient.create_topics() -- Kafka protocol --> brokers/controllers
          | successful exit                                    |
          v                                                    v
simulator: Producer.produce(key, payload) -----------------> partition leader
                                                              |
                                                        follower replica
```

The simulator's `initialize()` now performs validation only. Its shared producer still sends the same keyed JSON contract. The Python library chooses partitions locally, discovers leaders through metadata and handles reconnection/retries. Spark's Kafka connector uses the same three broker bootstrap addresses; its processing/state/sinks are unchanged. Kafka never executes the client's Python source. The administrative request mechanism is described in the [Python AdminClient reference](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html) and [Kafka protocol](https://kafka.apache.org/39/design/protocol/).

To rerun the provisioning check after the cluster is ready:

```bash
docker compose run --rm --no-deps kafka-init
docker compose exec simulator python -m infrastructure.inspect_cluster
```

Terraform can later take over topic ownership by importing existing topics and replacing this provisioning job. Terraform/operator tooling is not part of this branch. Source examples: [Kafka topic CLI](https://kafka.apache.org/39/operations/basic-kafka-operations/), [Confluent Terraform](https://docs.confluent.io/cloud/current/clusters/terraform-provider.html).

## Fault rules and lifecycle

| Equipment | Error-code rule | Immediate threshold | Sustained 60 seconds |
|---|---|---|---|
| generator | E104 → COOLING_SYSTEM_FAULT (HIGH) | engine_temperature >90 → ENGINE_OVERHEATING (HIGH) | oil_pressure <25 → SUSTAINED_LOW_OIL_PRESSURE (HIGH) |
| pump | P201 → MOTOR_FAULT (HIGH) | vibration >7 → EXCESSIVE_VIBRATION (HIGH) | flow_rate <120 → SUSTAINED_LOW_FLOW (MEDIUM) |
| compressor | C301 → COMPRESSOR_OVERLOAD (HIGH) | discharge_temperature >100 → HIGH_DISCHARGE_TEMPERATURE (HIGH) | discharge_pressure <5 → SUSTAINED_LOW_DISCHARGE_PRESSURE (MEDIUM) |

One OPEN incident per equipment/fault type; distinct faults can coexist. First qualifying event opens a deterministic UUID5 from equipment/type/triggering UUID. Further abnormal events advance last_seen_at and evidence without changing detected_at. Three consecutive non-abnormal readings resolve an incident. A later recurrence gets a new incident ID. Telemetry recovery is not proof of maintenance or physical repair.

Evidence stores event UUID, sensor/value/unit/operator/threshold or error code, Kafka topic/partition/offset, and sustained start/duration/required duration. The original operational tables remain compatible:

- `equipment`: primary-key equipment_id, constrained equipment_type, equipment_name, created_at. Idempotently seeded from the fleet.
- `equipment_faults`: UUID primary key, equipment FK, fault_type, constrained detection_method/severity/status, detected_at, last_seen_at, resolved_at, JSONB evidence, source_partition, last_source_offset. Lifecycle checks and a partial unique index enforce consistency; equipment and status/time indexes support inspection. Full DDL: `database/init.sql`.

The foreachBatch sink consumes every output and uses one transaction per micro-batch. It writes ordered lifecycle changes, guards replay by fault ID and partition/offset, and prevents resolved incidents being reopened by replay. The replay check precedes insertion, so old opening events cannot conflict with newer recurrences. Persistence errors roll back the batch and fail the query. The container then restarts and replays from its checkpoint. The unique-open constraint fails conflicting histories explicitly rather than silently merging incidents. This is checkpoint replay plus an idempotent sink, not an unconditional end-to-end exactly-once guarantee.

## Optional Jira Cloud maintenance workflow

Create a Jira Cloud Kanban space with a Task work type and a workflow such as To Do, In Progress, In Review and Done. Technicians use Jira's board to assign and complete maintenance. In the ignored `.env`, set `JIRA_ENABLED=true`, site URL, API base URL, Atlassian account email, API token, project key and Task issue type ID. A scoped personal token with Jira work read/write permissions uses `https://api.atlassian.com/ex/jira/<cloudId>` as `JIRA_API_BASE_URL`; the site URL is used for ticket links. See [Atlassian token setup](https://support.atlassian.com/atlassian-account/docs/manage-api-tokens-for-your-atlassian-account/) and [Jira REST v3](https://developer.atlassian.com/cloud/jira/platform/rest/v3/api-group-issues/). Keep the token in local configuration; it is passed only to `jira-worker`. The worker requires outbound HTTPS, no public inbound endpoint or Jira CLI.

On first enabled Spark startup, PostgreSQL records a persistent activation timestamp. The detector queues only newly inserted OPEN incidents at or after that time. Existing incidents, replayed committed events, and archive backfills do not create tickets. A later recurrence attaches to the same outstanding maintenance job for the equipment/fault type, even if that job is still waiting for a Jira ticket. A different fault type or machine gets its own job. After Jira reports a Done status category, a future new sensor incident opens a new maintenance job. Until the next status poll, the previous local maintenance state still applies.

The queue is the `jira_ticket_outbox` PostgreSQL table; the incident and queued work commit in the same transaction. `jira-worker` polls it approximately every two seconds. Each new Jira task contains a searchable `sproj-maintenance-<maintenance UUID>` label and opening evidence. The worker reads Jira statuses approximately every 15 seconds. It links all associated incidents to the ticket for reporting; sensor recovery never closes Jira work. The worker polls completed tickets as well, so a technician reopening a ticket reactivates it if there is no newer outstanding job. An older ticket reopened while a newer job exists is flagged for review.

To inspect the integration:

```bash
docker compose logs -f jira-worker
docker compose exec postgres psql -U telemetry -d telemetry_db -c 'SELECT * FROM gold.maintenance_tickets;'
docker compose exec postgres psql -U telemetry -d telemetry_db -c 'SELECT maintenance_id,state,attempt_count,last_error FROM jira_ticket_outbox;'
```

Temporary preflight failures and explicit rate limits are retried with backoff. If a create response is lost, or the worker stops while a create might be in flight, the worker searches Jira by the stable label before taking further action. A missing search result is not proof that creation failed, because Jira indexes can lag. After six unsuccessful reconciliation searches the request requires review. With the worker running, search Jira for the maintenance label and use one of these commands for a reviewed request:

```bash
docker compose exec jira-worker python -m integrations.jira.main --reconcile <maintenance-uuid>
# Only if an operator has verified that no corresponding Jira ticket exists:
docker compose exec jira-worker python -m integrations.jira.main --retry-confirmed-absent <maintenance-uuid>
```

For production Azure deployment, a PostgreSQL outbox relay can publish to Azure Service Bus. This preserves the atomic incident/queue write and lets a consumer receive durable messages without database polling. Service Bus duplicate detection does not make the external Jira create request atomic, so retain the maintenance ID and reconciliation logic.

Preserve the PostgreSQL volume with its maintenance mappings. Resetting the database discards these mappings but does not delete or close work in Jira; reconcile any outstanding Jira work before enabling a reset demo again.

Jira integration tests (unit tests do not contact the real Jira site):

```bash
docker compose run --rm --no-deps jira-worker python -m pytest integrations/jira/tests -q
docker compose exec -e RUN_DATABASE_TESTS=1 spark python -m pytest tests/integration/test_jira_outbox.py -q
```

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
docker compose exec broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:9092 --list
docker compose exec broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:9092 --describe --topic equipment.telemetry
# Sample keys, partitions and values (bounded)
docker compose exec broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker-1:9092 --topic equipment.telemetry --from-beginning --max-messages 6 --property print.key=true --property print.partition=true --property print.offset=true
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

## Silver and gold inspection

```bash
docker compose exec -T postgres psql -U telemetry -d telemetry_db -f /dev/stdin < database/report_examples.sql
# Real database tests; fixtures roll back and leave no test rows.
docker compose exec -e RUN_DATABASE_TESTS=1 spark python -m pytest tests/integration/test_postgres.py tests/integration/test_layer_storage.py -q
```

Use `-T` with `docker compose exec` when piping input on systems that require it.
Defaults shown; use your configured database credentials. The gold fleet view's
default freshness threshold is 120 seconds, allowing normal archive/curation delay.
It distinguishes fresh telemetry from an equipment-health judgement. The view
changes to STALE as time passes even when no new telemetry arrives.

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
RUN_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_deployment.py tests/integration/test_kafka_cluster.py -v -s
# Actual PostgreSQL replay, uniqueness and rollback assertions (leaves no test data)
docker compose exec -e RUN_DATABASE_TESTS=1 spark python -m pytest tests/integration/test_postgres.py -v
```

The full integration test requires several minutes. It checks all partitions and keyed routing, all three queries, normal flow, faults, evidence, deduplication, recurrence, temporary conditions, malformed archival, pending state across a Spark restart, container recreation with persistent storage, and PostgreSQL outage/replay. It uses bounded polling. Run it on a fresh idle demo; intentionally injected faults from another terminal invalidate its normal-flow assumptions. The cluster tests additionally inspect replica placement, stop the active controller to verify election, stop a partition leader to verify leader failover and the ISR write pause, then restore it and verify acknowledged delivery. Run failure tests serially. Unit tests exercise topic configuration consistency and all nine rules, validation, deterministic IDs, state serialization, stale/duplicate timestamps, gaps, isolated machines, ground truth and healthy telemetry.

## Persistence, recovery and shutdown

| State | Storage |
|---|---|
| Broker logs | named volumes broker_1_data through broker_3_data at /var/lib/kafka/data |
| Controller metadata | named volumes controller_1_data through controller_3_data at /var/lib/kafka/data |
| PostgreSQL | named volume postgres_data at /var/lib/postgresql/data |
| Parquet archive | ./data/telemetry → /data/telemetry |
| Independent checkpoints | ./data/checkpoints → /checkpoints (archive/, detection/, silver/) |
| Ground truth / control queue | ./data/ground_truth and ./data/control |

If changing an in-container storage path, update its Compose mount as well. Bind directories are created by Compose and must be writable. Linux deployments may need ownership adjustments; the initial local demo images use root for application writes. Mount configuration read-only. Checkpoints and _spark_metadata must travel with the archive. Ordinary startup/shutdown never deletes data.

```bash
docker compose restart spark       # keeps pending detection and source progress
docker compose restart broker-1    # affected writes pause until ISR recovers
docker compose restart controller-1 # two other voters maintain quorum
docker compose restart postgres    # failed sink batch replays after recovery
docker compose stop                # safe pause
docker compose down                # remove containers/network, retain state
docker compose up -d               # resume
# DESTRUCTIVE, explicit opt-in: all demo state is lost
scripts/reset_demo.sh --yes-delete-demo-data
```

Do not delete checkpoints to "fix" an ordinary restart. Changes to state schema, fleet semantics, rules, source partitioning, subscriptions or output paths can require a deliberate migration or development reset. Kafka retention can expire unavailable backlog; failOnDataLoss=true reports that condition rather than hiding it. PostgreSQL and Spark checkpoints must be restored consistently; independently restoring an old database or deleting checkpoints is not supported reconciliation.

## Limits and future mapping

Kafka now demonstrates replicated storage and controller quorum recovery across processes. Local Spark and PostgreSQL remain single processes; all services still share one physical host. All three queries share an application process: failure/restart can interrupt them even though their source progress, sinks and checkpoints are independent. Silver retains late valid events and updates historical minute statistics; the live detector still ignores non-newer timestamps. The gold fleet view evaluates LIVE/STALE/NO_DATA at query time, but does not create offline incidents. No retrospective incident correction, producer outbox, file compaction, production auth/TLS or full observability platform is provided. Checkpointed state grows with registered machines, not total events; no idle state timeout is used because absence cannot resolve a fault. Validated telemetry and minute statistics are now stored in PostgreSQL; raw bytes remain in bronze Parquet. SQL reporting views are evaluated on demand. The single-driver writer and unpartitioned detail tables target the demo rate, not unlimited industrial history. See architecture guidance for retention and scale-out boundaries.

The component boundaries allow future simulator→real devices/Container Apps, Kafka→Event Hubs Kafka endpoint, Spark→Databricks, PostgreSQL→Azure Database for PostgreSQL and Parquet/checkpoints→ADLS Gen2. Such migration still requires authentication, network, storage and deployment work. This deliverable provides telemetry storage, fault persistence, Jira maintenance ticket creation/status synchronization and reporting datasets. Power BI report authoring, ML and automated technician dispatch remain future work; gold provides a defined reporting interface.

See `VERIFICATION.md` for the actual execution results from implementation.
