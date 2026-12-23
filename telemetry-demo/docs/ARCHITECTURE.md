# Architecture and code navigation

## Start here: what runs, and what reads from where?

`main.py` starts one Spark application containing three long-running queries.
Starting one query does not wait for it to finish before starting the next.

| Job entry point | Reads from | Processing | Saves to |
|---|---|---|---|
| `bronze/archive_raw_telemetry.py` | Kafka topic `equipment.telemetry` | Preserve original bytes and source metadata | Raw Parquet files (bronze) |
| `detection/detect_faults.py` | The same Kafka topic, independently | Validate messages; compare readings with rules; maintain sustained/recovery state | PostgreSQL incidents and transition history |
| `silver/process_archived_telemetry.py` | Committed bronze Parquet files | Validate, deduplicate, save numeric readings, calculate minute statistics | PostgreSQL silver tables and gold minute table |

The incident writer updates `equipment_faults`. The SQL view
`gold.fault_incidents` exposes those records for reporting. Find this view and the
other gold reporting definitions through [the gold dataset index](../stream_processor/gold/README.md).
An SQL view does not require another Python processing job or another physical copy.

### The exact paths on disk

On the host, the bronze archive is `telemetry-demo/data/telemetry/`, with subfolders
such as `equipment_type=generator/` and `equipment_type=pump/`. Compose mounts this
as `/data/telemetry` in the Spark container. Parquet is a file format; bronze is
the role those files play as original source evidence.

The historical processor watches for new committed files and remembers which it
has processed in `data/checkpoints/silver/`. It reads existing committed files on
its first run, then incrementally reads newly added files. It does not reread the
entire archive each trigger. No Kafka consumer is involved in this file-reading job.

### Kafka consumer versus Spark query

`read_kafka_telemetry.py` builds a read plan; `.writeStream.start()` starts a query.
Spark's installed JVM Kafka connector creates/reuses actual KafkaConsumer client
objects for its partition-reading tasks. A consumer is a client object with broker
connections, not a server, a Python file, or an entire Spark application.

The two Kafka-reading queries each use a generated group ID and separate Spark
checkpoints. They independently read all three partitions. They do not divide
messages between archival and fault detection. There is no fixed application-level
count of two client objects: consumer instances are managed and pooled by Spark.
Spark's data readers use explicit partition assignment (`assign`); Kafka's normal
one-partition-per-member rule for group-managed subscriptions should not be used
to infer Spark task allocation. Processing progress is in Spark checkpoints, not
Kafka-committed consumer offsets.

## The organizing philosophy

Organize code by the responsibility it owns. Keep business decisions readable
without requiring a Spark session or database. Make storage and streaming explicit
at the edges. Introduce an abstraction when there are real implementations to share,
not simply because another backend might exist someday.

Bronze, silver and gold describe data contracts, not three required technologies.
This demo uses immutable Parquet for source evidence and PostgreSQL schemas for
validated detail and reporting. It is a local medallion implementation, not a claim
of a managed lakehouse or a distributed transaction across every layer.

Two paths have different latency requirements:

```text
                                  +--> detection --> operational incidents/history
Simulator --> Kafka --------------+
                                  +--> bronze Parquet --> silver PostgreSQL
                                                            |
                                                            +--> gold PostgreSQL
                                                                 statistics/views
```

The operational detector reads Kafka directly so it does not wait for the archive's
30-second trigger. Historical analytics reads the committed bronze archive: a
reporting failure can be replayed independently of incident detection. Validation
is shared through `common/telemetry.py`; neither path learns faults from simulator
scenario labels. Detection and curation have separate checkpoints but currently
share a Spark process, so process failure can interrupt both.

## Read the code in this order

```text
telemetry-demo/
  common/
    telemetry.py                 Wire contract and strict validation
    provenance.py                Stable hash of fleet/rules configuration
    config.py                    Fleet, rules and scenario definitions
  stream_processor/
    main.py                      Composition root: wire dependencies and start queries
    settings.py                  Validated runtime paths, intervals and batch bounds
    read_kafka_telemetry.py       Exact point where Kafka read plans are defined
    schemas.py                   Spark's best-effort wire parser
    supervision.py               Query failures, progress and heartbeat
    bronze/
      archive_raw_telemetry.py   Kafka input -> original bytes in Parquet
    silver/
      validation.py              Pure event/rejection conversion and fingerprinting
      save_validated_telemetry.py PostgreSQL writes for accepted readings and input outcomes
      process_archived_telemetry.py Parquet input -> silver readings and gold minutes
    gold/
      minute_summaries.py         Calculate and save minute sensor statistics
      README.md                   Find gold incident/status/quality SQL views
    detection/
      lifecycle.py               Pure fault transition decisions
      state.py                   Spark's checkpointed-state adapter
      save_fault_incidents.py    PostgreSQL writes for incidents and transition history
      detect_faults.py           Kafka input -> live fault detection
    inspect_archive.py           Read-only bronze inspection CLI
  database/
    init.sql                     Original equipment/incident schema
    connection.py                Shared PostgreSQL connection configuration
    initialize.py                Migrate, register fleet and processing configuration
    migrate.py                   Ordered SQL migration runner with checksum protection
    jira_outbox.py               Attach new live incidents to maintenance and queue creation
    migrations/
      001_silver_and_incident_history.sql
      002_gold_reporting.sql
      003_jira_maintenance.sql
  integrations/jira/             Independent Docker worker for Jira Cloud maintenance
    main.py                      Worker loop and operator reconciliation commands
    jira_client.py               Authenticated REST API calls
    create_fault_tickets.py      Outbox delivery and stable correlation labels
    sync_ticket_status.py        Poll technician workflow status
    ticket_repository.py         Persist queue state and Jira snapshots
    settings.py                  Runtime connection and polling configuration
  config/                        Domain configuration, not executable orchestration
  simulator/                     Synthetic device behavior and manual scenario controls
  infrastructure/                Kafka topic ownership and cluster inspection
  scripts/                       Human-facing operations and verification
  tests/
    unit/                        Business contracts without running services
    integration/                 Real Spark/Kafka/PostgreSQL boundaries and recovery
```

`main.py` should remain a map of the application. It should not acquire SQL,
threshold logic, payload cleanup, or reporting calculations. Job filenames identify
their purpose: `detect_faults.py` and `process_archived_telemetry.py`. Persistence
filenames identify what they save: `save_fault_incidents.py` and
`save_validated_telemetry.py`. Functions are named
with verbs (`validate_archived_message`, `save_latest_equipment`,
`add_event_to_minutes`); datasets use nouns describing their grain. Avoid generic
`manager`, `helper`, `utils`, and deep inheritance hierarchies.

New code depends on contracts in `common`, not simulator internals. Domain logic
must not depend on gold. Gold may depend on validated detail and operational facts.
SQL schema and view definitions live together in versioned migrations rather than
being scattered through the Spark composition root.

## Bronze: evidence at Kafka-record grain

One archived row represents one Kafka record. Original key/value bytes, topic,
partition and offset are authoritative. Equipment/type/time columns are only
best-effort routing hints; they do not certify validation. Invalid messages and
Kafka tombstones are preserved. Logical duplicate deliveries remain in bronze.

Files remain at `data/telemetry/equipment_type=...` intentionally: naming a layer
does not justify moving a live archive or invalidating existing checkpoints.
The native Spark file sink's `_spark_metadata` identifies committed files. Readers
must respect it. Do not rewrite, compact, rename or delete files beneath the active
sink; a future compaction job should write a separate managed dataset.

No date partition or raw retention change is applied automatically to the existing
archive. Date partitioning, retention and compaction need an explicit migration
with a new output/checkpoint, not an in-place change to a running file sink.

## Silver: trusted detail and input accountability

| Dataset | Grain | Why it exists |
|---|---|---|
| `silver.telemetry_events` | One accepted event UUID | Typed equipment/time/error fields, source lineage and configuration version |
| `silver.sensor_readings` | One event UUID + sensor name | Numeric value, canonical unit and threshold-breach flag for SQL analysis |
| `silver.source_records` | One topic + partition + offset | Record every accepted, duplicate or rejected delivery without counting retries |
| `silver.rejected_records` | View of rejected source records | Original bytes/key and actionable reason, including event-ID content conflicts |
| `silver.equipment_latest` | One machine | Quick current readings plus event time and last accepted receipt time |

The sensor table uses numeric rows rather than one physical table per equipment
type. This deliberately revisits the earlier per-type-table suggestion: the wire
contract is already sensor-keyed, and a normalized reading table makes sensors
queryable without schema migrations for every new sensor. Values remain numeric;
JSONB is only a convenience snapshot in the latest-state table. The tradeoff is
five reading rows per current event and a join for historical queries. New sensors
still require an approved wire-contract/configuration change.

Abnormal physical readings are valid silver data. `threshold_breached` means that
at least one configured sensor threshold was crossed, including a sustained rule
whose duration has not yet qualified. It does not mean a fault incident opened.
Error codes remain on the event. Rule configuration and units are versioned.

A repeated Kafka location is a replay and has no effect. A new location with an
existing event UUID and identical normalized content is a duplicate delivery.
Changed content with the same UUID is quarantined as `EVENT_ID_CONFLICT`. Formatting
and JSON property order do not create a content conflict. Duplicate deliveries
cannot refresh a machine's freshness or inflate statistics.

Late valid events remain in history and update the appropriate historical minute.
They cannot replace newer latest readings. The operational detector deliberately
retains its existing policy of ignoring non-newer event timestamps; this change
does not implement retrospective correction of incident decisions.

`received_at` is bronze `archived_at`, the first durable pipeline observation time,
not a claim of device transmission or broker receipt time. Kafka's own timestamp
remains in bronze. Archive backlog therefore affects analytics latency; freshness
also checks the event timestamp so replayed old data is not marked live. Future
clock-skew limits and trusted gateway timestamps require a real-device contract.

## Gold: useful datasets, not just aggregation

| Dataset | Stored or view | Grain / interpretation |
|---|---|---|
| `gold.sensor_minute_summary` | Incrementally stored table | Equipment + sensor + UTC minute + processing configuration |
| `gold.fault_incidents` | SQL view | One incident, enriched with equipment, duration and opening provenance |
| `gold.daily_fault_summary` | SQL view | Detection day + equipment type + fault + severity |
| `gold.equipment_status` | SQL view | One machine with LIVE/STALE/NO_DATA and current open-fault counts |
| `gold.daily_data_quality` | SQL view | Bronze receipt day with accepted/duplicate/rejected delivery counts |

Gold can contain a detailed incident fact as well as aggregates. The operational
`equipment_faults` table owns the mutable lifecycle needed by future service work;
`gold.fault_incidents` presents that lifecycle for reporting without a second writer
or a separate copy to synchronize. Open incident duration is null until resolution.
Sensor-recovery duration is not repair time, downtime, or a service SLA.

Minute statistics preserve count, sum, min, max and threshold-breach count. The
average is generated as sum/count; combining minutes requires weighted averages,
not averaging averages. Sparse and partial minutes are allowed, including the
current minute. Counts describe actual accepted samples, not a promised 60 samples
or a count of continuous abnormal seconds. Late arrivals can revise old minutes.
Configuration versions have separate rows so different threshold/unit definitions
are not silently merged.

Daily fault counts describe incidents detected on that UTC date and their CURRENT
status. They are not an end-of-day backlog snapshot. Daily quality counts count
deliveries, not distinct sensor readings. Views compute their results when queried;
only minute statistics are materialized. Consider scheduled materialization when
actual report load justifies it.

Fleet freshness uses query time, so silence turns into STALE even without an
incoming event. NO_DATA distinguishes a machine never seen by silver. LIVE means
fresh telemetry, not healthy equipment. The default stale interval is 120 seconds,
allowing ordinary 30-second archive and 10-second curation triggers. This is a
current-state view, not a persisted offline incident/history or a diagnosis that a
machine is powered off.

## Shared contract and intentional policy differences

Validation means checking whether a message is usable telemetry: registered
identity, matching Kafka key/type, UTC time, expected sensors and finite numeric
values within physical bounds. It does not mean the machine is healthy. Both
paths call the same `common/telemetry.py::validate_event` contract. For example,
95 C is an accepted reading that can also qualify for an overheating incident.
The state adapter performs this validation before applying any fault rule.

| Situation | Live fault detection | Historical silver/gold |
|---|---|---|
| Invalid message | Skip detection and log source coordinates | Preserve bronze bytes; record structured quarantine reason |
| Same event delivered again unchanged | Ignore its non-newer timestamp; database offset guards make output replay safe | Record a duplicate delivery, without another accepted event or minute contribution |
| Valid late event | Ignore non-newer event time; do not revise live decisions | Retain it and update its original minute; do not replace newer latest readings |
| Same UUID with changed content | No global UUID-conflict registry in the live detector; timestamp policy still applies | Quarantine the conflicting delivery |
| Replay of already committed work | Checkpoint state plus incident source-offset guards | Source-location and event-UUID guards prevent duplicate detail/statistics |
| Historical archive backfill | Not an input to this job | Only analytical detail/statistics are written; no operational incident or external action is generated |

The UUID-conflict row is a documented remaining boundary, not a claim that both
paths always accept identical event histories. A shared durable validated stream
would be an option if stronger cross-path identity semantics become a requirement.
It is not added for this naming/clarity change.

Both paths receive the same configuration version at startup. Incident evidence
includes event UUID, source topic/partition/offset, rule ID and configuration version.
`processing_configurations` holds the corresponding fleet/rule document. Versioned
detector state refuses a changed fleet/rule document until explicitly migrated.
Sampling-interval changes also require a reviewed state migration; they are not
covered by the fleet/rule hash. Records older than the first versioned checkpoint
cannot prove their previous configuration.

## Operational history and provenance

`fault_transitions` appends OPENED and RESOLVED snapshots in the same transaction
as the incident change. Repeated observations update the current incident, not the
opening evidence. Unique transition keys prevent duplicate history on replay.
Existing incidents receive explicitly marked `backfilled=true` history; their
original opening evidence cannot be reconstructed from the old mutable row.

`processing_configurations` stores a SHA256-addressed fleet/rule document. New
silver events and incident evidence carry its version. Replaying an old archive
for the first time uses the configuration doing that processing; it does not imply
we know which historical configuration existed at device emission time. Changes to
rules/fleet still require a deliberate detector-state migration; settings must not
silently reinterpret active checkpoint state.

## Transactions, recovery and growth

Curation reads at most `SILVER_MAX_FILES_PER_TRIGGER` bronze files per batch and
iterates rows on the driver. Accepted events, readings, outcomes, latest state and
minute increments commit in ONE PostgreSQL transaction. A failed commit fails the
query; checkpoint replay skips already committed source locations. Replaying after
a committed-but-uncheckpointed batch cannot add the same minute contribution twice.
This follows Spark's requirement to make `foreachBatch` side effects idempotent.
There is no atomic transaction spanning bronze, detection and analytical curation.
A fault can appear before its corresponding analytical readings.

The current writer is intentionally single-driver for a 30-event/second demo.
File limits bound a normal batch, not an absolute row/memory limit for arbitrarily
large historical files. Scale-out will need staging/COPY and set-based merges or
partitioned writers; preserve the same keys and transactional guarantees.
PostgreSQL detail currently has no automated retention/partitioning and should not
be presented as an unlimited telemetry warehouse. At one event/second per machine,
30 machines produce about 2.59 million events and 12.96 million sensor rows/day.
For longer-lived deployments, plan retention and move colder silver detail to
managed columnar storage while keeping the operational/reporting interfaces clear.

New numbered migrations apply on startup even for existing PostgreSQL volumes.
Applied SQL files are immutable and checksummed; add another migration to change
the schema. Bronze and detector checkpoint paths are preserved; curation has its
own new `data/checkpoints/silver` checkpoint and initially backfills committed
bronze. Ordinary startup does not delete existing state. Backfill may temporarily
lag the live detector.

Keep bronze metadata/checkpoints and PostgreSQL backups consistent. Restoring an
older database while keeping newer checkpoints can skip committed data; deleting
checkpoints alone is not a supported recovery procedure. Rebuilding analytics under
new validation/rules requires an explicit coordinated rebuild of silver outcomes,
detail, latest state and minute summaries, without changing operational incidents.
No destructive rebuild is performed automatically.

## Jira maintenance integration

The detector remains the owner of sensor incident state. In its existing database
transaction, a newly opened, eligible incident attaches to one outstanding
maintenance job for `(equipment_id, fault_type)` or creates a job and a row in
`jira_ticket_outbox`. An activation timestamp excludes older Kafka events on the
first enabled deployment. The archive/silver processor does not use this queue.

`jira_maintenance_tickets` stores a stable maintenance UUID (the first incident's
ID), the Jira issue ID/key and the most recently observed technician status.
`jira_incident_links` relates any number of recurring sensor incidents to the
same job. A database uniqueness constraint protects active job identity. The
detector and status synchronizer lock the same equipment row for short local
transactions so an observed completion and a recurrence cannot race silently.
The detector creates new maintenance only after the previous job is complete
according to the latest Jira snapshot; a recurrence during the polling interval
can remain associated with the earlier job. Sensor recovery alone never releases
the outstanding maintenance slot.

The worker runs independently from Spark and uses committed outbox rows. It
records SENDING before posting, reconciles ambiguous or interrupted submissions
through a stable Jira label, and preserves ambiguous requests for review rather
than blindly duplicating a potentially successful create. The local queue and
Jira are separate systems, so this does not promise distributed exactly-once
creation. Status polling uses the immutable Jira issue ID; gold exposes both
incident-grain and maintenance-grain views. Technicians interact with Jira
directly; Power BI can later read PostgreSQL without making Jira API calls.

Only the worker receives Jira credentials. It has no dependency on Spark health
or Kafka availability, and HTTP calls occur outside database transactions. A
future Azure Service Bus relay can deliver the outbox work to a queue consumer
without changing the incident/maintenance identity or transactional boundary.

## Where future features belong

- Jira extensions belong in `integrations/jira/`; preserve the transactional outbox
  and keep external HTTP calls out of Spark's detector and incident transaction.
- Power BI: read the named `gold` datasets using a restricted reporting identity.
  It should not parse raw bytes or own fault detection.
- New report: define its grain and meaning first; add a gold view or explicitly
  materialized table through a migration. Add Python only if computation needs it.
- New equipment/sensor/rule: update the shared contract/configuration and its
  tests; evaluate detector checkpoint migration before deployment.

References: [medallion responsibilities](https://learn.microsoft.com/en-us/azure/databricks/lakehouse/medallion),
[Spark 3.5.6 streaming and foreachBatch](https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html#foreachbatch),
[PostgreSQL INSERT/ON CONFLICT](https://www.postgresql.org/docs/16/sql-insert.html).
