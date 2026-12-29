# KPI Engine deployment handoff

Use this runbook to prepare a native Windows or Linux installation, restart an existing installation, and recover individual tables after an outage. The active pipeline is SQL Server → DuckDB staging → shift calculations → RocksDB → results API. The dashboard controls these services and can be closed independently.

## 1. Record the site settings

| Item | What the deployment agent needs |
| --- | --- |
| Host and runtime | Pythonf 3.11 or 3.12, Microsoft ODBC Driver 18, and the driver's native platform dependencies. Run commands from the repository root. |
| SQL Server | For each source, record its source ID, databases, credential delivery method, and the deployment identity's catalog and data permissions. For CDC tables, verify the capture instance, required columns, and access to the retained LSN range. |
| Storage | Durable, writable paths for `duckdb.path`, `duckdb.temp_directory`, `calengine.state_path`, and `ipc.run_directory`. Plan capacity for the database, WAL, journal, retained snapshots, temporary files, and backups. |
| Calendar | Site timezone, production-day start, and shift IDs and boundaries. Overnight shifts belong to the production date on which they start. |
| Availability | Maximum supported outage, catch-up time budget, backup location, operator responsible for approving a baseline, and how the host restarts the services after a reboot. |
| Network | Approved bind addresses and allowed clients. Dashboard defaults to `127.0.0.1:8766`, results API to `127.0.0.1:8767`, and internal service IPC to authenticated loopback. The dashboard has no operator login. Limit its reach to trusted operators. |

Prepare `config/config.yaml` and `kpis/` for the target site. Deliver credentials through the site's secret mechanism and configure the source's environment variable names where needed. Share this runbook and the deployment settings with the agent. Keep secrets, the IPC key, local databases, WALs, logs, and production records out of the release bundle. Transfer operational backups through the site's approved backup channel.

### Retention and recovery settings

| Setting | What it controls |
| --- | --- |
| SQL Server CDC cleanup retention | Duration SQL Server keeps CDC change history. The actual test at restart is whether the next LSN is still within the selected capture instance's readable interval. |
| SQL Server application data retention | How much original source table data remains available for a baseline or a keyed poll. Set `duckdb.tables.<name>.source_retention_hours` if the source guarantees a bounded history for a timestamped table. The engine uses it to restrict declared KPI coverage. |
| `duckdb.tables.<name>.retention_days` | Raw age-based retention for a bounded native CDC replica. Four production days means the current production date and the three preceding production dates. |
| `duckdb.tables.<name>.poll_window_days` | Production days reconciled by a bounded keyed poll. With `poll_full: true`, a reference poll reads the full table. |
| `duckdb.tables.<name>.persistent` | No local age-based expiry for a master or reference table. Source deletes still apply for mutable replicas. |
| `calengine.cutoff_days` and `calengine.kpis.<id>.cutoff_days` | Rolling shift query window, measured in 24-hour intervals. The per-KPI setting overrides the engine default. |

Set SQL Server CDC cleanup retention longer than the expected outage plus worst-case catch-up and an operating margin. For a 10-day outage target, 14 days is an example only if the remaining four days cover catch-up and margin. Ask the DBA to confirm the cleanup job configuration and the readable bounds for every relevant capture. A newly created or changed capture can have less available history than the cleanup policy. [SQL Server CDC job configuration](https://learn.microsoft.com/en-us/sql/relational-databases/track-changes/administer-and-monitor-change-data-capture-sql-server) · [Capture instance minimum LSN](https://learn.microsoft.com/en-us/sql/relational-databases/system-functions/sys-fn-cdc-get-min-lsn-transact-sql)

The DBA can inspect the cleanup row's `retention` in minutes with `EXEC sys.sp_cdc_help_jobs` in the CDC database. The service account may have permission to inspect the capture interval without permission to read cleanup job settings. For each capture, record `sys.fn_cdc_get_min_lsn` and `sys.fn_cdc_get_max_lsn` and map valid endpoints to time with `sys.fn_cdc_map_lsn_to_time` for monitoring. A measured interval is an observation, and production sign-off needs the configured cleanup policy as well. [Cleanup job fields](https://learn.microsoft.com/en-us/sql/relational-databases/system-tables/dbo-cdc-jobs-transact-sql) · [Mapping LSNs to source commit time](https://learn.microsoft.com/en-us/sql/relational-databases/system-functions/sys-fn-cdc-map-lsn-to-time-transact-sql)

Size staging coverage for the longest KPI that reads each table. Because DuckDB retention is aligned to the production-day boundary, four production days can cover less than 96 elapsed hours. A 96-hour KPI should have an extra production day of local raw coverage at a fixed-offset site, plus any margin needed for upstream retention and read delay.

### Example configuration fragment

Merge this fragment into the target site's existing YAML. Replace the example source ID, database, table, capture, key, and column names with values verified through discovery. Define the source separately under `mssql.sources`.

```yaml
cdc:
  enabled: true
  poll_interval_seconds: 5
  catchup_window_minutes: 60
  max_capture_lag_seconds: 900

duckdb:
  max_worker_connections: 8
  tables:
    example_production:
      source_id: plant-mes
      database: PlantMES
      schema_name: dbo
      source_table: ExampleProduction
      primary_key: [ProductionID]
      required_columns: [ProductionID, EventTime, Quantity]
      event_timestamp: EventTime
      cdc_enabled: true
      cdc_capture_instance: dbo_ExampleProduction
      cdc_mode: all
      sync_mode: cdc_mirror
      retention_days: 4
    example_reference:
      source_id: plant-mes
      database: PlantMES
      schema_name: dbo
      source_table: ExampleReference
      primary_key: [ReferenceID]
      required_columns: [ReferenceID, Name]
      cdc_enabled: false
      persistent: true
      poll_full: true
      poll_interval_seconds: 600

calengine:
  cutoff_days: 2
  loop_interval_minutes: 5
  workers: 4
```

A bounded source without CDC uses `cdc_enabled: false`, a verified key, an event timestamp, and `poll_window_days`. Use `poll_isolation: snapshot` where SQL Server has snapshot isolation enabled and the DBA has approved the workload. Polling reconciles rows visible during the scan. Inserts or changes that occur and disappear between polls require CDC or a separate history source. A maintained master table can also use native CDC with a controlled full baseline, `persistent: true`, and no event timestamp. [SQL Server isolation levels](https://learn.microsoft.com/en-us/sql/t-sql/statements/set-transaction-isolation-level-transact-sql)

## 2. Install and start

Install the native SQL Server driver before the Python dependencies. Create the virtual environment if needed. Use the service account and the same working directory for setup and runtime so that paths and credentials resolve consistently.

**Windows PowerShell**

```powershell
py -3.11 -m venv runtime/venv
$py = '.\runtime\venv\Scripts\python.exe'
& $py -m pip install -r requirements.txt
& $py main.py validate-config
& $py main.py list-kpis
```

**Linux**

```sh
python3.11 -m venv runtime/venv
kpi_python=./runtime/venv/bin/python
"$kpi_python" -m pip install -r requirements.txt
"$kpi_python" main.py validate-config
"$kpi_python" main.py list-kpis
```

The remaining examples use `python` from the activated environment. On Windows, `& $py` runs the same commands without activating the environment.

1. Preview source metadata with `python main.py discover tables kpis --kpi KPI_ID --metadata` or **KPI library → Discover source tables**. Verify the source IDs, databases, tables, required columns, nonnullable unique keys, capture instances, timestamp mappings, and any lossy type conversions. Save the reviewed table configurations and each KPI's source bindings.
2. For a fresh deployment, initialize complete CDC replicas using the controlled baseline procedure in section 4. Use regular `duckdb start` when resuming existing replicas. Keyed polling tables get their first poll on sync. New **Continuous CDC only** replicas start at the current capture position when configured. Mutable change-only replicas require a baseline before dependent KPI totals can run. The append-only option requires genuinely insert-only behavior and sufficient event coverage.
3. Start the services and inspect status before enabling or trusting dependent results. Enable KPIs under `calengine.kpis` or in the dashboard after verifying their source coverage. A KPI prepares its own results and checkpoint using its declared sources.

```sh
python main.py duckdb start
python main.py duckdb status
python main.py calengine start
python main.py calengine status
python main.py api start
python main.py api status
```

If the dashboard performed the baseline while DuckDB was running, use status to confirm the existing owner. Confirm a published staging version, per-table states, and at least one successful scheduled calculation. A **Degraded** pass can still supply unaffected KPIs. The dashboard runs separately with `python main.py dashboard`. For approved network access pass `--host HOST_IPV4` to the dashboard or to `api start`, or set `results_api.host` in YAML for the API. Use the configured port if it differs from the default.

Use `calengine stop` before `duckdb stop` and wait for both to report `stopped` before copying or replacing their stores. Use `api stop` as needed. Logs are under `ipc.run_directory`, normally `storage/runtime`. These commands manage the processes on the running host. The deployment owner verifies the site's restart-on-reboot policy separately.

Restart DuckDB after changing its staging path, source connections, or worker limits. Use **Apply poll interval** for a live replication interval change. KPI SQL, enablement, cutoff, and cadence reload between calculation cycles. Restart both owners after changing the production calendar or raising the calculation worker limit.

## 3. What happens after an outage

| Situation at restart | Engine behavior | Operator action |
| --- | --- | --- |
| Offline for 10 days and the next LSN is still readable | Replays from the last committed LSN. During catch-up the table is excluded from dependent KPI runs. Once caught up, a table with four-day DuckDB retention retains the configured four production days. | Start normally and wait for catch-up. Monitor each table's status. |
| Offline for 10 days and four-day CDC cleanup has passed the next LSN | Records a retention gap and keeps the last committed replica. Unrelated tables continue syncing. | Approve a new baseline for the affected table if a fresh replica from surviving source rows meets the recovery requirement. |
| Both CDC history and required source rows are gone | The missing rows cannot be inferred from the remaining LSN interval or an empty result. | Recover the historical interval from a verified backup, archive, or retained copy. Decide separately how to rebuild prior results. |
| A four-day table uses keyed polling | The next successful poll reconciles the current window against SQL Server by the verified key. | Use **Poll now** to queue an immediate reconciliation if needed. |
| Source CDC capture is stale or a source read fails | The failed table is reported and remains ineligible for dependent KPIs. Healthy tables can commit. Recoverable failures retry on later passes. | Check capture, connectivity, source clock, and the individual table error. |
| Capture instance, schema, database recovery identity, or staged keys conflict | The engine can require resync even with sufficient retention. | Verify the source identity, projection, keys, and capture before approving a replacement. |

Restarting replication can recover the raw mirror within its coverage. Scheduled calculation only recomputes shifts within each KPI's cutoff. For example, a two-day cutoff after a ten-day outage may leave eight days of results missing or stale. Preserve the old results and plan a separate historical rebuild if those dates are required.

## 4. Recover one CDC table

1. On the **DuckDB** tab or in `python main.py duckdb status`, identify the exact source ID, database, schema, table, and error. Capture the current staging version and the reported gap. Check the saved initialization mode and configured retention.
2. For a complete replacement, determine which source rows still exist and whether a backup or archive is needed for earlier records. Coordinate a pause of writes and schema changes on the affected source scope. Keep SQL Server CDC capture running and wait until it has processed the outstanding changes. Keep the pause through baseline completion.

**Dashboard procedure**

In **DuckDB → Baseline**, choose **Snapshot baseline + continuous CDC**. Confirm the controlled conditions and explicitly approve archiving and replacing an existing local replica when prompted. Wait for the table's baseline job to show `done`. Inspect `failed` jobs before retrying. The archive stays in the local DuckDB store.

**Offline CLI procedure**

Stop the calculator and DuckDB and take a coordinated backup. Configure the table for a snapshot. Omitting `initial_load` for a table with `retention_days` selects a bounded snapshot. `initial_load: full` reads the full source table and prunes to local retention before publishing. A persistent snapshot without age-based retention keeps the complete staged projection.

```sh
python main.py initialize-cdc --source SOURCE_ID --database DATABASE --schema SCHEMA --table TABLE --controlled --replace
```

The command is destructive to the prior active copy on success. Use `--replace` only for an approved replacement and omit it for a new table. The dashboard replacement action can archive the prior local copy. For a first-time controlled start of all configured CDC tables with no checkpoints, use `python main.py duckdb start --controlled` only during the coordinated pause and confirm the outcomes before restoring writes. For a frozen **Initial snapshot only** table, use `python main.py load-history --full --source SOURCE_ID --database DATABASE --schema SCHEMA --table TABLE` while DuckDB is stopped and confirm SQL Server snapshot isolation is available.

After a successful baseline, resume source writes per the approved procedure, check that regular DuckDB sync publishes the new version, then verify the dependent KPIs finish. The prior CDC gap stays in the audit trail even after a replacement. If the source pause cannot be obtained, keep exact KPI totals blocked while arranging a supported recovery. A **Continuous CDC only** start captures changes from a new position and leaves untouched existing rows outside a mutable replica.

## 5. Implementation map

1. [LSN manager](../src/industrial_kpi_engine/ingestion/lsn_manager.py) calculates the first unread LSN by incrementing the last committed one and verifies the capture's minimum and maximum. The high-water mark is sampled per database per pass. `cdc.catchup_window_minutes` targets a 60-minute commit-time slice by default and selects an LSN boundary. A source transaction can exceed that target. `cdc.max_capture_lag_seconds` defaults to 900 and controls whether a stale capture can feed dependent KPIs.
2. [Synchronization manager](../src/industrial_kpi_engine/ingestion/synchronization_manager.py) prepares and commits tables individually. [CDC apply](../src/industrial_kpi_engine/ingestion/cdc_sync.py) checks the retained interval again before checkpoint advancement. Staging mutations, journal entries, and the table's LSN checkpoint share one DuckDB transaction. Failed uncommitted work rolls back. A crash between a table commit and cycle publication leaves the table checkpoint durable. The next pass validates the scope before publishing it. Retention pruning waits until the table has caught up to the sampled fence and passes the configured freshness check.
3. [Keyed polling](../src/industrial_kpi_engine/ingestion/window_poll.py) reads into a staging table, reconciles keys and rows, and commits the poll coverage with the changes. Poll coverage is separate from native CDC checkpoints.
4. [Replication service](../src/industrial_kpi_engine/replication_service.py) supplies a pinned staging version and coverage over authenticated loopback IPC. The pin excludes unavailable tables. A single DuckDB writer coordinates this with replication. Long-running scans, baseline work, or pinned SQL can delay the next pass. Lease expiry interrupts queries and replication waits for their read transactions to close.
5. [Shift scheduler](../src/industrial_kpi_engine/computation/sql_cycle.py) gives each KPI its own job, cadence, cutoff, and commit. Each job uses the earliest available source cutoff and checks raw coverage before running its shift SQL. Shifts use half-open intervals, with an inclusive start and exclusive end. Cycle-local caching requires matching bindings and dependencies. [State store](../src/industrial_kpi_engine/state_engine/state_store.py) commits the KPI's results and checkpoint together and preserves its prior results on failure. DuckDB replica identity is carried into the saved KPI state.
6. [Data API](../src/industrial_kpi_engine/results_api.py) serves saved RocksDB results and committed DuckDB rows. In the portal, open **APIs**, add an API user, and issue a scoped bearer token. Anyone who can reach the dashboard can manage API users and tokens until dashboard authentication is enabled. Use HTTPS through a trusted proxy on an untrusted network.

   - Send `Authorization: Bearer YOUR_TOKEN` with data requests. `/health` checks the listener.
   - `GET /api/v1/kpis` lists KPI IDs and shifts. `GET /api/v1/results?kpi=KPI_ID&date=YYYY-MM-DD&shift=B` returns saved results. Use `shift=all` for all shifts. Inclusive `from` and `to` support up to 31 production dates. Pass `next_offset` as `offset` along with `result_version` on subsequent pages. The existing `/api/kpis` and `/api/results` paths also require tokens.
   - `GET /api/v1/duckdb/tables` lists registered identities. Query `GET /api/v1/duckdb/rows?source_id=SOURCE&database=DB&schema=dbo&table=TABLE` while DuckDB replication runs. Pass `next_offset` as `offset` along with `version` on subsequent pages. DuckDB scope grants access to every registered table. After HTTP 409, start again at offset zero.
   - Back up `api_access.sqlite3` under `ipc.run_directory` with local runtime state. Disabling a user revokes all their tokens. Re-enabling them lets an operator issue new tokens.

## 6. Backup, validation, and sign-off

- For a coordinated backup, stop the calculator and DuckDB and confirm both are stopped. Back up the configured DuckDB file and its WAL if present. Create the RocksDB checkpoint in a new destination with `python main.py state-db --calengine backup DESTINATION`. Keep the matching configuration and KPI SQL with the backup inventory. Record the backup time and source identity.
- For a restore, keep the originals and use a compatible pair of backups. Restore and validate them on an isolated instance with reviewed source access. The saved DuckDB identity and source versions matter when reusing RocksDB state. If older LSNs have expired, follow the table-level recovery procedure. With DuckDB stopped, `python main.py --status` includes recent CDC retention gaps when they exist.
- On the deployment host, run config validation and check SQL Server connectivity, source capture and isolation settings, local disk capacity, and service access. Restart once and verify every expected table is present. Use `last_sync_at`, per-table status, capture lag, and poll time to check progress. A version can stay stable during a pass with no publishable changes.
- On an isolated copy, record the outcomes for a restart within retained CDC history, a restart after the CDC floor passes a checkpoint, failure of one table while others advance, and restoration of the paired backups. Verify that an unaffected KPI can finish during a partial sync. Reconcile representative approved SQL Server, DuckDB, and RocksDB shift totals with the same queried time boundaries, including inserts, updates, deletes, and an overnight shift.
- Record the verified outage horizon and measured catch-up time, backup restore result, unfinished historical backfills, dashboard/API access restrictions, and the owner of post-deployment monitoring. Treat these as deployment acceptance evidence. A successful normal sync alone establishes steady-state operation.

For related implementation notes, see [Reliability and recovery](RELIABILITY.md) and [the repository README](../README.md).
