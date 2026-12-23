# Gold datasets: sensor statistics and incident reporting

Gold means data prepared for a reporting purpose. It includes individual incident
facts as well as aggregates. This directory contains the Python calculation for
minute statistics and this index to the reporting definitions implemented in SQL.

| Dataset | Where calculation/definition lives | Storage and purpose |
|---|---|---|
| `gold.sensor_minute_summary` | [minute_summaries.py](minute_summaries.py) | Stored minute counts, averages, minimums, maximums and threshold-breach counts |
| `gold.fault_incidents` | [002_gold_reporting.sql](../../database/migrations/002_gold_reporting.sql) | View of each incident, joined with equipment, duration and opening provenance |
| `gold.daily_fault_summary` | [002_gold_reporting.sql](../../database/migrations/002_gold_reporting.sql) | View of daily incident cohorts and their current status |
| `gold.equipment_status` | [002_gold_reporting.sql](../../database/migrations/002_gold_reporting.sql) | View of current telemetry freshness and open fault counts |
| `gold.daily_data_quality` | [002_gold_reporting.sql](../../database/migrations/002_gold_reporting.sql) | View of accepted, duplicate and rejected source deliveries per day |
| `gold.fault_maintenance` | [003_jira_maintenance.sql](../../database/migrations/003_jira_maintenance.sql) | One row per sensor incident, including optional associated Jira status and delivery state |
| `gold.maintenance_tickets` | [003_jira_maintenance.sql](../../database/migrations/003_jira_maintenance.sql) | One row per maintenance job, including its Jira status, linked incident count and active sensor count |

## How an incident reaches gold

```text
Kafka
  -> detection/detect_faults.py: validate and evaluate rules
  -> detection/save_fault_incidents.py: save operational incident and history
  -> PostgreSQL equipment_faults + fault_transitions
  -> SQL view gold.fault_incidents
  -> SQL view gold.daily_fault_summary
```

Views query the existing operational records; there is no second incident writer
or copied incident lifecycle to synchronize. The live detector does not wait for
bronze archival or gold minute summaries. Incident duration measures telemetry
recovery, not verified repair time.

When Jira is enabled, the detector also queues maintenance in the incident
transaction. The separate Jira worker writes technician status snapshots.
Recurring sensor incidents can share a Jira ticket. Use `gold.maintenance_tickets`
to count maintenance jobs and `gold.fault_maintenance` to count sensor incidents
and compare their lifecycles. Both views are suitable for future Power BI reports;
no separate Jira connection is required for them.

## How minute statistics reach gold

```text
New bronze Parquet files
  -> silver/process_archived_telemetry.py
  -> silver/save_validated_telemetry.py: accept a new event once
  -> gold/minute_summaries.py: accumulate its numeric readings
  -> PostgreSQL gold.sensor_minute_summary
```

Silver detail and minute increments commit in one transaction. Duplicate/replayed
inputs cannot add another contribution. Minute summaries support historical charts;
the detector uses original valid readings and sustained state, not minute averages.
An average can hide a short peak and cannot prove continuous abnormality.

SQL table/view definitions remain in immutable, checksummed migrations. New gold
reports should define their row meaning and add a new migration; no Python file is
needed for a report fully expressible as a SQL view.

Try [report_examples.sql](../../database/report_examples.sql) for inspection, and
read [ARCHITECTURE.md](../../docs/ARCHITECTURE.md) for the complete flow and policies.
