# Implementation and verification

## Processing names and two-path clarity — 9 December 2026

Retained direct Kafka fault detection alongside Kafka-to-Parquet archival and a
separate Parquet-to-silver/gold historical processor. Renamed the two `stream.py`
entry points to `detect_faults.py` and `process_archived_telemetry.py`, and their
`postgres.py` writers to `save_fault_incidents.py` and
`save_validated_telemetry.py`. Kafka source construction is now explicitly named
`read_kafka_telemetry.py`; bronze writing is `archive_raw_telemetry.py`.
`minute_summaries.py`, SQL migrations, rule logic, query IDs and checkpoint paths
were retained. The Spark image is tagged `1.2.1`.

`main.py` names the two separate Kafka read plans before starting the three jobs.
Each entry point describes its input/output and purpose. The architecture guide
now traces the exact source, processing, storage and checkpoint for each job and
records validation, duplicate, late-event and replay policies. The gold README
indexes the incident/status/quality SQL views so they are discoverable alongside
the Python minute-summary calculation. Live UUID-content conflict detection
remains a documented limitation; this clarity change does not add another topic
or change detector semantics.

### Executed checks

Testing used a disposable repository copy, temporary bind directories and the
separate Compose project `group28-telemetry-naming-check`. Original demo runtime
data and volumes were not used or reset. No other containers were running at the
start of this task.

| Check | Result |
|---|---|
| Host unit suite | 63 passed in 5.08 seconds |
| Final-image unit and actual PostgreSQL suites | 69 passed in 6.03 seconds: 63 unit plus 6 database tests |
| Full real Kafka/Spark/PostgreSQL deployment suite | All 4 passed in 214.27 seconds |
| Compose validation, image build and complete startup | Passed; nine services healthy and topic provisioning exited successfully |
| Compilation, renamed-import inspection and Git whitespace | Passed |

Six additional unit cases exercise the actual live state adapter and archived
validation contract: healthy/abnormal acceptance, malformed and invalid readings,
duplicate timestamps, preserved event/configuration provenance, and late history
that does not rewrite live incident decisions. Live tests exercise pending
sustained state across restart, container recreation with persistent state,
PostgreSQL outage/replay, duplicate/conflicting deliveries, and reconciliation of
all gold minute statistics against silver detail.

For shutdown, the simulator was stopped first. Kafka end offsets were inspected
and compared with committed archive/detection checkpoints and silver source-record
counts. All three partitions were drained: end offsets 3456/2880/2307, totaling
8,643 input records. Spark was then stopped before the remaining infrastructure.
The disposable test containers, network, volumes and temporary data were removed;
the user's original demo data and volumes were retained.

Kafka topology, rule thresholds, data contracts and SQL migration contents were
unchanged. No new Jira or Power BI connection, deployment isolation or retrospective
incident correction is claimed.

## Bronze, silver and gold — 8 December 2026

Added a responsibility-based processor structure and an architecture/navigation guide
in `docs/ARCHITECTURE.md`. Bronze retains the original Parquet path and checkpoint;
a third streaming query reads committed bronze files into PostgreSQL silver detail,
source outcomes/quarantine and latest state. Newly accepted events increment gold
minute statistics in the same transaction. Gold also exposes incident facts, daily
fault counts, current fleet freshness and daily data-quality views. Operational fault
detection remains a separate Kafka fast path, now with opening/resolution history
and configuration provenance. Existing SQL schemas are upgraded through ordered,
checksummed migrations; historical transition backfills are explicitly identified.

### Executed verification

Testing used a disposable copy of the demo and a separate Compose project,
`group28-medallion-check`, with dedicated volumes/bind directories and no host
Spark UI port. Existing `group28-telemetry` volumes and repository runtime data were
not reset or used for fault injection. The disposable test deployment, volumes and
temporary data were removed after verification.

| Check | Result |
|---|---|
| Compose configuration, image builds, complete deployment | Passed; nine services healthy and provisioning job exited successfully |
| Final-image unit tests | 57 passed |
| Actual PostgreSQL tests | 6 passed, including original sink replay/rollback, silver/gold atomicity, deduplication, conflicts, late events, freshness, immutable transitions and migration checks |
| Upgrade from the original schema | Passed in a separate temporary database; existing resolved incident retained, history marked backfilled |
| Existing full deployment/recovery suite | 3 passed in 176.20 seconds; sustained state/restart, container recreation with retained data, PostgreSQL outage/replay |
| New actual Kafka → bronze → silver → gold test | Passed in 29.66 seconds; duplicate/conflicting payloads, checkpoint restart and complete statistics reconciliation |
| Compilation and Git whitespace checks | Passed |

The final combined in-image unit/database run reported **63 passed in 4.97 seconds**.
The three existing deployment tests and the new analytics test were executed
separately. The analytics test's single-statement reconciliation compared every
gold minute count, sum, minimum, maximum and threshold-breach count against the
underlying silver detail, without inconsistent snapshots during concurrent writes.

During verification an earlier combined test collection found duplicate module
basenames; the new files are now named `test_layer_contracts.py` and
`test_layer_storage.py`, and combined collection passes. The upgrade test also
required explicitly supplying the configured credential when opening its disposable
database, since the existing connection's informational DSN omits the password.
Both test-harness corrections were included before the final passing run.

### Remaining boundaries

No Jira HTTP integration or Power BI report was authored. The change prepares
reporting contracts and documents future integration ownership. Gold freshness is
a query-time current-state classification, not an offline incident/history. Late
silver events revise analytical minutes but do not retrospectively correct live
fault decisions. Reporting views are computed on demand; only minute statistics
are materialized. Source detail has no automatic retention or compaction policy,
and the writer intentionally targets demo throughput on one driver. No host-loss,
large-scale load, cloud deployment or independent-database-restore guarantee is
claimed. Kafka failover tests were not repeated because Kafka configuration and
publishing logic were unchanged.

## Current branch: multi-node Kafka — 8 December 2026

Implemented on `feature/kafka-multi-node-cluster`, based on the existing SProj repository. The deployment now contains three dedicated Kafka brokers (node IDs 1–3), three dedicated KRaft controllers (101–103), simulator, Spark and PostgreSQL. A finite `kafka-init` service provisions the application topic before the clients start. All Kafka services use the existing pinned native ARM64 `apache/kafka:3.9.1` image. Custom application images are tagged `1.1.0`.

The topic configuration is versioned in `config/kafka_topics.yaml`: three partitions, replication factor 2 (one leader copy plus one follower copy), minimum ISR 2, delete cleanup and seven-day retention. Broker-internal offset and transaction topic replication factors are also configured to 2. Controllers maintain their separate three-voter metadata quorum. The producer keeps idempotence/acks=all and now explicitly names the existing `consistent_random` partitioner. Simulator startup validates the provisioned topic rather than creating it. Spark's native Kafka source bootstraps through all three brokers; fault detection, archive and database sink logic are unchanged.

At the user's request, the previous demo's containers, volumes, archive, checkpoints, controls and ground truth were removed before initializing the new topology. Old application image tags (`1.0.0` and implicit `latest`) were also removed after the replacement passed verification. No unrelated Docker resources were pruned.

### Executed verification

| Check | Result |
|---|---|
| Compose validation, custom image build and complete startup | Passed; nine running services healthy and kafka-init exited 0 |
| Host unit tests | 42 passed in 5.01 seconds |
| Unit tests inside final Spark image | 42 passed in 4.86 seconds |
| Existing live deployment tests | All 3 passed: complete fault demo/persistent recreation, PostgreSQL interruption/replay, retained sustained start |
| Dedicated live Kafka cluster tests | All 3 passed in 26.53 seconds after correcting a leader-placement assertion |
| Actual PostgreSQL sink replay/uniqueness/rollback test | 1 passed in 0.05 seconds |
| Repeated provisioning against existing topic | Passed without topic recreation or configuration changes |
| `scripts/verify.sh` | Passed; inspected brokers, replicas/ISR, controller quorum, equipment and faults |

The existing three deployment tests exercise the complete real pipeline and all three fault-detection methods, temporary abnormality avoidance, malformed archival, deduplication, recovery, recurrence, Spark checkpoint recovery, all-container recreation with persistent state, and PostgreSQL failure recovery. All seven distinct integration tests passed against real services; no Kafka, Spark or PostgreSQL service was mocked.

Cluster tests verified three registered brokers, balanced preferred replica placement across all three brokers, exactly two distinct replicas per telemetry partition and synchronized ISR=2. They stopped the active controller, observed election of a different controller, and confirmed acknowledged publication with the remaining quorum. They also stopped a telemetry partition's leader, observed promotion of its follower, read a previously acknowledged record through a real Kafka consumer from the promoted leader, and confirmed that min ISR=2 prevented acknowledged writes while that partition had only one synchronized replica. An unaffected partition remained writable. Restarting the broker restored ISR=2 and acknowledged publication.

An initial assertion incorrectly required active leaders to remain evenly distributed immediately after container recreation. Kafka can retain promoted leaders until its preferred-leader rebalance runs. The assertion now checks balanced preferred replica placement and valid active leaders; all three cluster tests were rerun successfully. The complete fault demo and database-outage tests had already passed and were not repeated for this test-only correction.

Final inspection showed brokers 1/2/3, controller voters 101/102/103, active controller 102 and metadata follower lag zero. All telemetry partitions had two synchronized replicas. Runtime memory was approximately 3 GB across the nine services at one observed steady-state snapshot; peak usage varies. Spark and PostgreSQL remain single instances and all services run on one Mac. RF=2/min ISR=2 deliberately pauses writes to affected partitions during replica loss; this branch does not claim uninterrupted write availability or resilience to host failure.

## Historical verification of the previous topology

The following entries describe the earlier single-node implementation and repository relocation, before this branch replaced that topology.


Verified on 1 December 2026 on macOS/Apple Silicon using Docker Desktop 4.65.0, Docker Engine 29.2.1 and native linux/arm64 containers. No emulation was configured. Host unit/integration orchestration used Python 3.11.14; application containers used pinned Python 3.11.11. Spark reported Java 17.0.21.1 and aarch64.

## Delivered implementation

- Four-service Compose deployment: official single-node KRaft Kafka, PostgreSQL, Python simulator and local Spark processor.
- Configured fleet of ten instances of each equipment type, independent stable NumPy random generators, stateful sensor relationships and configurable sampling.
- Shared strict telemetry contract; atomically queued manual controls, optional scheduled scenarios and separate append-only JSONL ground truth.
- Independent native Spark Kafka streaming sources/checkpoints: raw binary Parquet archive and checkpointed pandas grouped-state fault detection.
- Nine configured rules covering error codes, immediate thresholds and continuous sixty-second abnormalities; gap handling, recovery, deterministic incident identifiers and recurrence.
- Transactional PostgreSQL lifecycle sink with replay guards, lifecycle constraints and an additional partial unique index.
- Inspection, demonstration, verification and explicitly destructive reset utilities; complete operational documentation and executable tests.

## Executed checks

| Check | Result |
|---|---|
| Official base-image manifests | Python, Kafka and PostgreSQL have native ARM64 variants |
| `docker compose config --quiet` | Passed |
| Custom container builds | Passed with Python/NumPy/Arrow native ARM64 dependencies and build-time Kafka connector resolution |
| `docker compose up -d --wait` | All four services healthy |
| Unit tests on host | 37 passed |
| Unit tests in Spark application image | 37 passed in 4.51 seconds |
| Actual PostgreSQL replay/ordering/uniqueness/rollback test | 1 passed in 0.07 seconds |
| Complete live deployment and PostgreSQL outage tests | 2 passed in 161.35 seconds |
| Additional original sustained-start assertion against ground truth | 1 passed in 0.22 seconds |
| Archive CLI filtered by equipment | Successfully read committed historical data and original payload bytes |
| Archive CLI malformed inspection | Successfully displayed three malformed records in the unknown partition |
| Python compilation / Git whitespace checks | Passed |

The deployment tests used actual Kafka, Spark, PostgreSQL and bind-mounted Parquet/checkpoints, without service mocks. They verified all thirty equipment keys and consistent routing across all three partitions, both streaming queries, healthy initial flow, error-code and threshold incidents, evidence, deduplication, last-seen advancement, recovery, recurrence, temporary abnormality suppression, malformed archival, Spark restart during pending sustained abnormality, and recreation of all containers without deleting persistent state. They also stopped PostgreSQL, observed a failed batch, restored PostgreSQL, and verified automatic Spark recovery and continued updates without duplicate incidents.

The separate PostgreSQL test exercised duplicate insertion, replayed observations, stale offsets, repeated resolution, replay of an old opening after recurrence, changed-partition rejection, the unique-open partial index, and transaction rollback against the actual database. Test-only records were rolled back.

For the restart check, COMP-001's scenario began at 18:29:42.964 UTC. Spark retained the first abnormal event at 18:29:43.950337 UTC across its restart and opened the incident at 18:30:44.097369 UTC. An additional assertion compared the retained start with the separate ground-truth log, proving that the pending clock had not restarted. The detector itself never consumes ground truth.

After the live scenarios, PostgreSQL contained thirty equipment records and five retained, resolved incidents (two separate GEN-001 occurrences, one PUMP-001 threshold fault, one COMP-001 sustained fault and one GEN-004 outage-test fault). There were zero OPEN incidents. All four services were healthy after final image refresh. Generated runtime data remains local and is excluded from Git.

## Scope of verification and remaining limits

All nine rules ran through ordinary Python unit tests; the real distributed pipeline exercised one rule from each detection method. The scheduled demo configuration was parsed/validated at application startup; its optional timed sequence was not enabled during the manual-control integration run. The helper demo and destructive reset scripts were reviewed but were not executed as a combined demonstration or destructive reset. No large-scale load test, broker-retention expiry test, abrupt producer-crash durability guarantee, cloud deployment or production high-availability test is claimed.

Kafka's single-broker limits, producer loss/retry behavior, shared-process query failure boundary, checkpoint migration/reset requirements, lightweight control-queue crash window and security scope are documented in README.md. There were no technical blockers remaining for local pipeline verification.

## Repository layout correction — 3 December 2026

Moved the self-contained demo under `telemetry-demo/` within the existing SProj Git repository and retained the same GitHub remote. Added an overall project README at the repository root. Run Compose and demo commands from `telemetry-demo/`.

Stopped and removed the demo containers without deleting volumes before moving its bind-mounted data. Rebuilt and restarted from the new location using `docker compose up --build -d --wait`; all four services became healthy. The Compose project name and named-volume identities are unchanged.

Rechecked 37 unit tests (37 passed in 4.55 seconds), the historical sustained-start/ground-truth assertion (1 passed in 0.14 seconds), and actual PostgreSQL replay/uniqueness/rollback behavior (1 passed in 0.06 seconds). The complete fault-injection suite was not rerun for this directory-only change because its fresh-demo assumptions do not match the retained historical incidents.

Confirmed the same Kafka topic UUID and three partitions, 30 equipment records and five historical incidents. Both Spark query checkpoint identities remained unchanged; logs showed resumed detection batch 8169 and continuing archival progress. The archive had 12,790 Parquet files before relocation, retained an unchanged sampled file checksum, and grew to 12,808 files after restart. Local runtime data is still ignored by Git.

Added a sourced explanation of Kafka administrative requests, producer publication, topic ownership, persistence and alternative provisioning conventions to the demo README. Application logic and topic provisioning ownership were unchanged.

## Jira maintenance integration — 23 December 2026

Verified on the existing local Docker deployment with its database and Kafka
volumes preserved. The worker authenticated to a real Jira Cloud Kanban space
and used its Task workflow. The integration was enabled locally in the ignored
environment file; no credentials are committed.

| Check | Result |
|---|---|
| Existing telemetry unit suite in Spark image | 63 passed |
| Jira worker unit suite in its own image | 8 passed |
| Real PostgreSQL integration suite (including the new outbox test) | 7 passed |
| Compose configuration, Spark and Jira worker image builds | Passed |
| Live simulator → Kafka → Spark → PostgreSQL → Jira | Passed |
| Live Jira workflow transitions → PostgreSQL gold views | Passed |

The live test stopped the Jira worker, injected an excessive vibration fault on
PUMP-009 and verified a committed PENDING outbox row. Restarting the worker
created KAN-1 and synchronized To Do. Moving it to In Progress via Jira's REST API
updated PostgreSQL. Clearing and then reinjecting the fault produced a second
sensor incident associated with KAN-1, with still only one maintenance request.
After recovery and a Done transition, another recurrence created KAN-2. Both
tickets were completed as test technician actions. Final Jira label searches
found exactly one corresponding issue for each maintenance UUID; the gold view
reported KAN-1 Done with two linked incidents and KAN-2 Done with one linked
incident, both with zero open sensor incidents and DELIVERED queue states.

The unit suite simulated failed preflight requests, rate limits, uncertain create
outcomes and reconciliation. The database test verifies activation cutoff,
historical handling, replay, recurrence, new work after completion and rollback.
The complete previous fresh-deployment test suite was not rerun on retained data.
The live simulator briefly restarted due to low host disk space and successfully
recovered; the targeted integration test and final reconciliation still passed.
All demo services were stopped at the end of verification. Local Jira test
tickets and database mappings were retained for inspection.
