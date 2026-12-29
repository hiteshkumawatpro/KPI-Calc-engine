# Industrial KPI Engine V1

The DuckDB replication service owns staging and syncs configured MSSQL tables. The calculation
service runs SQL KPI files against one committed staging version over authenticated loopback IPC.
It saves rolling shift results in RocksDB.

## Fresh checkout

Use Python 3.11 and install the runtime packages from `requirements.txt`. SQL
Server replication also requires Microsoft ODBC Driver 18.

```powershell
py -3.11 -m venv runtime/venv
$py = '.\runtime\venv\Scripts\python.exe'
& $py -m pip install -r requirements.txt
Copy-Item config/config.yaml.example config/config.yaml
& $py main.py validate-config
& $py main.py dashboard
```

Use the copy command on a fresh checkout. On Linux, create the environment
with `python3.11 -m venv runtime/venv`, use `runtime/venv/bin/python`, and
copy the configuration with `cp`. The sample starts with no registered
sources. Use the deployment handoff to add site settings and initialize
replication. Databases, checkpoints, logs, and issued API credentials are
local runtime state.

## Dashboard

From the repository root, run `python main.py dashboard` and open
`http://127.0.0.1:8766`. Use `--port` to choose a different local port if it is occupied.
The **KPI Engine** dashboard uses Python's standard-library HTTP server and plain HTML,
CSS, and JavaScript. For LAN access, pass the host machine's LAN IPv4 address, for example
`python main.py dashboard --host 192.168.1.20 --port 8766`, and open
`http://192.168.1.20:8766` from a browser. Anyone who can reach that address has the
dashboard's operator controls. DuckDB and calculation IPC still listen on loopback.
With the default loopback binding, remote operators can use an SSH local port forward.

- **DuckDB** shows staging readiness and per-table sync details, provides start/stop and a
  queued sync, and lets you inspect and edit table configuration. Its **DB Sources** tab
  adds or edits SQL Server connections in the owning YAML file while masking stored
  credentials. Restart DuckDB after saving connection changes. Table row event time and
  CDC apply time are shown separately. A forced sync covers the registered scope.
  Each table commits independently. **Degraded** means the cycle published with table errors.
  Failed tables retry on later sync cycles. A CDC table marked **Requires resync** needs a
  new baseline. KPIs wait if any of their source tables failed in the pinned version.
  The scheduler gives each table one attempt per cycle. It accepts the legacy
  `cdc.max_retries` setting for configuration compatibility.
  Each table shows its retention in production days or **No expiry**. **View data**
  reads the last committed local copy with exact primary-key filters, ascending or descending
  key order, and paging. The viewer shows the table version and sync status even when a
  table needs attention.
  **Poll now** forces one configured rolling or reference table to reconcile in the next sync
  cycle, even when its own interval is still running. The row shows queued, polling, completion,
  or failure and the last committed poll time. New polling tables with active connection and
  staging settings are picked up on the next sync.
  **Delete** beside a configured table confirms removal from `config.yaml` and DuckDB,
  lists the enabled KPIs it will disable, and clears the table's active sync state.
  Native CDC journal history and saved KPI results are retained.
  Use **Baseline** or **Start CDC** on a CDC-capable table to queue a snapshot or a
  start from the current log position. A snapshot requires paused source writes and drained
  CDC until it finishes. Replacing a replica requires confirmation and archives its prior copy.
- **KPI library** bulk-imports and edits DuckDB SQL. Use **Discover source tables** to review all
  KPIs, or **Discover** next to one KPI to preview its sources. The preview shows shared table
  dependencies, keys, CDC and staging modes, and issues. Open **Proposed YAML** to review the exact
  changes, then use **Apply all to config.yaml** for an issue-free plan. **Calculation engine** refreshes the catalog, registers
  new KPIs as disabled, and sets enablement, cutoffs, cycle minutes, worker count and cadence.
  `every_n_cycles: 1` runs every scheduled cycle. A value of `2` runs on the first scheduled
  cycle and every second one thereafter. A manual calculation queues work without advancing
  that cadence. Each worker processes one KPI at a time. The active worker count returns to
  zero between cycles.
- **RocksDB results** filters saved shifts by KPI, production date and shift, and pages
  through the rows of a selected result.
- **APIs** shows the data API address, manages listener access, and builds copyable KPI
  results requests with page size, offset, and result version.
- **Query testing** runs a read-only SELECT on a configured source. Choose **DuckDB KPI SQL**
  to paste a saved KPI query, or **SQL Server** to enter native SQL. Keep
  `:period_start` and `:period_end` in the query and select both datetimes in the site's timezone.
  The preview also fills the production-date and shift labels from the local calendar.
  Leave the source on **Auto-detect from SQL** to join configured databases on one SQL Server
  using `database.schema.table` names. Choose a source or default database when an unqualified
  table needs an explicit context.
  A preview returns up to 200 rows. The RocksDB pane displays saved results by KPI, date, and shift.
- **Settings** edits the repository YAML files and masks stored credentials. Dashboard saves
  validate YAML and rewrite formatting and comments.

For each new table with SQL Server CDC enabled, choose a startup mode in the KPI library
preview and preview again before applying. Existing replicas keep their configured mode.
The discovery footer explains any Apply blocker and keeps the mapping review and Preview
controls visible while you scroll through the tables.
Inside a table, use **Preview table** to check its current choices and enable
**Save table configuration**. You can preview and save a table while others need review.
The preview refreshes after each save. Use **Apply all to config.yaml** to save remaining
changes, including the KPI source bindings, once the plan is clear.

In a KPI discovery preview, select **Keep table persistent** for a master table. This writes
`persistent: true` to the shared table's DuckDB configuration and removes age-based expiry.
A persistent table can use native CDC with a full baseline, or `poll_full: true` and
`poll_interval_seconds` for complete keyed reconciliation. Neither requires an event timestamp.
For a table with an event timestamp, **Periodic keyed polling** also works with persistence
unchecked. Each poll then reconciles only the configured retention window.
Updates and deletes from the source still apply for mirrored tables. When converting a rolling
poll, restart DuckDB to reconcile the full table using the existing poll cadence. Changing
retention days or timezone on an initialized bounded CDC table requires a new baseline.
A production-day start change keeps the committed coverage floor until the new cutoff advances it.

When a KPI needs more columns from a configured table, discovery lists the SQL dependencies,
the configured projection, any published DuckDB projection reported by replication, and the
columns to add. Apply extends the existing projection and preserves other table settings.
The DuckDB table list shows **Schema update pending** while saved columns are missing from
the published table. KPI binding errors also list pending columns for their configured sources.
An expanded polling table backfills its retained window or reference rows on the next poll
after restarting DuckDB. The projection and data publish together. Removed columns, changed
keys and incompatible existing column definitions are rejected during expansion.

For native CDC, the selected capture must include the expanded projection. Use **Baseline**
on the DuckDB table row or run a controlled `--initialize --controlled --replace` to backfill it.
CDC-only tables need a controlled snapshot
to gain historical coverage, or explicit replacement to restart from a new capture position.
For snapshot-only staging, use `load-history --full --replace`.

| Startup mode | Initialization after saving |
| --- | --- |
| Complete initial snapshot + continuous CDC | Use the controlled snapshot workflow below. |
| Initial snapshot only | Run `python main.py load-history --full --source SOURCE_ID --database DATABASE --schema SCHEMA --table TABLE` while DuckDB is stopped. Requires SQL Server snapshot isolation. Use explicit `--replace` to refresh an existing frozen snapshot. |
| Continuous CDC only | Reads inserts, updates and deletes from the first sync. KPI totals require a complete baseline. |
| Continuous CDC only (append-only) | Starts on the first sync for a new insert-only replica. |

A snapshot-only table uses its capture time as the latest available KPI window boundary. It
does not refresh on a sync cycle.

The shared header tracks whether DuckDB and the calculation engine are running or stopped
on every page and flags unavailable or unhealthy services. An engine between cycles shows
Idle, with any last-cycle error shown separately. The sidebar reports managed memory and
storage for DuckDB, RocksDB and the query cache. DuckDB disk usage includes its database
and WAL. Resource monitoring is off by default. Turn it on in the sidebar for an immediate
reading and updates every minute in a visible tab. Turning it off stops measurement requests
without affecting service status. The query cache releases memory at the end of each cycle.

New binaries and replication settings take effect after restarting the relevant services.
KPI SQL, enablement, cadence, cutoff and cycle interval reload between calculation cycles.
Use **Apply saved settings** to reschedule calculation now or **Apply poll interval**
to reload DuckDB's polling frequency. Saved YAML and active intervals are shown separately.
For older service processes, stop and start them from their dashboard tab. The results browser
can read RocksDB directly in read-only mode while a legacy calculator is running.
Restart DuckDB and calculation before increasing the calculation worker limit. Use the table
action above or the controlled CLI workflow below to initialize or rebuild a CDC snapshot.

## Saved KPI results API

Turn on the separate read-only API from **APIs** or run `python main.py api start`.
Use `api status` and `api stop` to manage it from the terminal. `python main.py api`
runs it in the foreground. The listener defaults to `127.0.0.1:8767`. Set
`results_api.host` and `results_api.port` in YAML or override them with `--host` and
`--port`. The API runs independently of the dashboard and uses the calculation
engine's local IPC while that service owns RocksDB.

- `GET /health` checks that the API is running.
- `GET /api/kpis` lists configured KPI IDs and shifts.
- `GET /api/results?kpi=beadapex_production&shift=A&date=2026-12-04` returns saved results
  for the selected production date and shift. Use `A`, `B`, `C`, `all` or a configured
  shift name or ID. Omit the shift to include all shifts. Use `from` and `to` for an inclusive
  range of up to 31 production dates. With no date filter, the API uses the current production date.

Responses group rows by shift and include each shift's queried data bounds and calculation time.
Use `limit` (default 100, maximum 1,000) and start at `offset=0`. The response includes
`total_rows`, `returned_rows`, and `page_count` based on the requested row limit. If the
4 MiB row-data cap shortens a page, the actual number of requests may be higher.
Pass the previous response's `next_offset` as `offset` and its `result_version` on each
subsequent request. Keep the KPI, shift, and returned `from` and `to` dates fixed.
Stop when `next_offset` is null. HTTP 409 means a newer result has been saved, so restart
at offset zero. Decimals and integers outside JavaScript's exact integer range
are returned as strings. Results use the active formula version. Empty matches return an empty
`shifts` array.

## Configure and start

Use Python 3.11 or 3.12 and Microsoft ODBC Driver 18 for SQL Server. From the repository root
on Windows, use the existing virtual environment. On Linux use `runtime/venv/bin/python`.

```powershell
$py = '.\runtime\venv\Scripts\python.exe'
& $py main.py --check-config
& $py main.py --discover --source primary-production --list-tables
& $py main.py list-kpis
```

Set the site values in [config/config.yaml](config/config.yaml).

- Put MSSQL connection settings and quoted credentials in `mssql.sources`.
- Set the plant timezone, production-day start, and real shift boundaries in `calendar` and
  `shifts`. These can also be set under `calengine`. Overnight shifts belong to their start date.
- Configure each replica in `duckdb.tables`. Set `source_id`, `database`, `schema_name`,
  `source_table`, and its verified `primary_key` or `key_index`. Set `event_timestamp` and
  `retention_days` to bound DuckDB history. With no `initial_load` setting, the controlled
  snapshot reads only the retained window. `initial_load: full` reads the complete source
  table and, when retention is set, prunes expired rows before publishing the baseline.
- Set `sync_mode: cdc_mirror` for inserts, updates and deletes. Use `incremental_append` for an
  append-only CDC source. A non-CDC append source needs `incremental_column`, a timestamp and
  bounded retention. Its bounded reconciliation checks unexpected updates, deletes and
  inserts behind the durable watermark. For mutable tables without CDC, rolling polling
  reconciles rows by their verified key.
- An exact bounded CDC mirror begins with a controlled snapshot and aligned CDC position.
  An N-day window includes the current production day and the previous N minus 1 production
  days. Rebuild an affected table's baseline after a staged key conflict with source
  writes paused and CDC drained.
- CDC resumes from each table's committed LSN after restart. Large backlogs are applied in
  commit-time slices using `cdc.catchup_window_minutes` (60 by default). Tables still catching
  up cannot feed KPIs. `cdc.max_capture_lag_seconds` defaults to 900 and blocks KPIs if the
  SQL Server capture job falls behind. Set it to `null` to disable the lag check.
- Set `source_retention_hours` on timestamped tables when the upstream system guarantees a
  limited history. The KPI engine enforces that coverage independently of DuckDB retention.
- Set `poll_interval_seconds` per polled table to keep slower source reads separate from
  the CDC cadence. Set `poll_isolation: snapshot` only on databases where SQL Server has
  enabled snapshot isolation. Polling uses a one-second lock timeout and low deadlock priority.
- Set the default `cutoff_days`, `loop_interval_minutes`, and `workers` under `calengine`.
  Enable KPIs under `calengine.kpis` and set `cutoff_days` on each KPI that needs a different
  window. Keep DuckDB raw coverage long enough for the longest enabled KPI window.

For a snapshot baseline, pause writes and DDL and wait for native CDC
to drain. Start with `duckdb start --controlled` and keep the pause until the log records
`controlled_baselines_completed`. Existing snapshot-only or expired CDC state requires an explicit
controlled replacement using `--initialize --controlled --replace` for the affected table while
the service is stopped. Use `duckdb start` for regular operation and for polling-only scopes.
See [outage recovery](docs/RELIABILITY.md) for retention gaps and backups.
Share the [deployment handoff](docs/DEPLOYMENT_HANDOFF.md) for native installation,
service startup, table-level recovery, and deployment acceptance.

Set `cdc_enabled: true`, `cdc_mode: all`, and `initial_load: cdc_only` to start at the current
log position. Use `sync_mode: cdc_mirror` to stage rows changed after the starting LSN.
Persistent master tables can use this mode without an event timestamp. Untouched existing rows
remain outside the replica, so KPI totals require a controlled baseline. The calculation dashboard
shows **Awaiting baseline** and lists all required change-only source tables for the KPI. Use
`sync_mode: incremental_append` only for insert-only sources with an event timestamp.
The first sync initializes new CDC-only replicas automatically. Applying the plan from the
KPI library queues sync when DuckDB is already running with the same source configuration.
CDC-only initialization creates empty staging and begins after SQL Server's last captured LSN.
For append-only sources, the engine reads the maximum event timestamp to mark earlier periods
as incomplete. KPI calculation waits for the entire requested window to be covered. To replace existing staging,
stop DuckDB and explicitly run `python main.py --initialize --source SOURCE_ID --database DATABASE
--schema SCHEMA --table TABLE --replace`. This discards the staged rows on successful
initialization. Restart DuckDB with `duckdb start`.

```powershell
& $py main.py duckdb start
& $py main.py duckdb status
& $py main.py calengine start
& $py main.py calengine status
```

Wait for a ready replication version before calculating. To stop, use `calengine stop`
and then `duckdb stop`. Service logs are in `storage/runtime`.

Inspect saved shift results with the state history command.

```powershell
& $py main.py state-db --calengine checkpoints
& $py main.py state-db --calengine history 'YOUR_KPI_ID' --category variable_shift --latest --limit 10
```

## Reset one KPI

Stop the calculation service, reset the KPI, and then start calculation again.

```powershell
& $py main.py calengine stop
& $py main.py delete kpi 'YOUR_KPI_ID'
& $py main.py calengine start
```

The reset clears the specified KPI's local calculation state. The next start recalculates
its current window if it is enabled.

## Add a SQL KPI

See [SQL KPI definitions](docs/KPI_PLUGIN_GUIDE.md) for SQL parameters and state keys.

Preview staging entries and KPI source declarations from the enabled SQL files.

```powershell
& $py main.py discover tables kpis
& $py main.py discover tables kpis --kpi beadapex_production --metadata
```

Discovery reads SQL Server catalogs. It defaults to seven days of raw retention for CDC
tables or a seven-day reconciliation window for non-CDC tables. Use `--kpi` to limit discovery,
including to a disabled KPI. `--metadata` shows one line per table. For full column and index
details, use `--full-metadata` and redirect standard error to a file. Discovery preserves
existing staging entries and reports ambiguous sources, keys, timestamps, captures, and column mappings
for review. Use `--retention-days` for a longer window and `--allow-lossy` only after reviewing
the listed conversions.

Add `--apply` to merge a clear plan into a single `config.yaml`. Applying rewrites the YAML
formatting and comments. It does not enable CDC, initialize staging, or read production rows.

With `cutoff_days: 2`, a cycle at 14:30 queries the preceding 48 hours. It clips the oldest
shift at 14:30 two days earlier and the current shift at 14:30 or the end of available
staged coverage, whichever comes first. It queries all shifts between them and skips future
shifts. Each shift key holds its latest result, which may cover only part of the shift.
When shift times change, restart DuckDB and Calengine with the same shift IDs. A recalculated
shift replaces the saved result for the same production date and shift ID. Older dates
keep their saved schedule and values.

Eligible subqueries share a bounded in-memory Arrow cache during each cycle. The scheduled
calculator writes results to RocksDB. Existing historical records and Kafka topics are
unaffected by starting it.
