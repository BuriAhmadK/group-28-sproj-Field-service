# Implementation and verification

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
