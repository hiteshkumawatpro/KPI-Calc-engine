# Development status

The **APIs** tab manages consumer accounts and scoped bearer tokens with finite or lifetime
validity on both localhost and LAN dashboard addresses. The data listener requires a token
for saved KPI results and registered DuckDB rows.
Raw pages use the replication owner's read-only table viewer.
KPI result pages support up to 1,000 rows, row counts and versioned offsets. The
calculator reuses shift metadata by saved commit for follow-up pages.
The APIs tab builds copyable requests for first and subsequent KPI result pages.

Source checkouts include a starter configuration and dependency manifest.
Site configuration, virtual environments and runtime stores stay local.

The [service architecture](docs/ARCHITECTURE.md) and
[data flow diagram](docs/kpi-calc-architecture.png) cover ingestion modes,
table-level commits, the shift worker queue, caching, RocksDB and the read API.
The [standalone HTML export](docs/kpi-calc-uml.html) includes a horizontal UML
component view and the detailed data flow poster.

## Rolling shift calculation

- Replication owns DuckDB staging. MSSQL CDC and keyed polling maintain committed source versions
  and coverage.
- Each table commits independently. Failed attempts roll back their table changes and CDC
  checkpoint. The next cycle retries recoverable failures and reports tables that need a baseline.
  The pinned staging version records table failures so unaffected KPIs can still run.
- Retained CDC resumes from each durable LSN in commit-time slices. Capture lag and catch-up
  block only dependent KPIs. A missing CDC interval is recorded with its LSN bounds and remains
  visible after an approved baseline replaces the replica.
- [Deployment handoff](docs/DEPLOYMENT_HANDOFF.md) documents configuration, restart scenarios,
  controlled table recovery, backups, and the evidence required for site acceptance.
- A pinned calculation uses the earliest available source cutoff. A clipped rolling window
  preserves an existing full-shift result with matching SQL. RocksDB records DuckDB replica
  identity and rejects continuation against a newly created staging lineage.
- Each KPI can set its own `cutoff_days` and otherwise uses the service default. The calculator
  queries shift intervals clipped to the trailing `cutoff_days * 24` hours.
  One pinned version and a bounded Arrow subquery cache are shared across KPIs in each cycle.
- Shift results and per-KPI checkpoints commit together in RocksDB under the existing
  `variable_shift` category. Each recalculated production date and shift ID replaces its
  prior stored start times in the same batch. Date filters use the saved production
  dates so older shifts remain readable after a schedule change.
- The dashboard and results API show one historical result per production shift.
  When older copies exist, they prefer complete coverage or the widest available partial interval.
- Calendar validation identifies the conflicting shift or production-day boundary.
  Bounded CDC tables keep their committed coverage and checkpoints when the production
  day start changes, with retention pruning advancing only when staged coverage permits.
- Scheduled yearly and monthly SQL, historical backfill, finalization, and Kafka publication have
  been removed from the calculator. It starts without a historical baseline.
- A scheduled KPI uses one DuckDB SQL file. The scheduler has no level selector or per-KPI
  dialect setting. Legacy reporting categories remain readable through the state CLI.
- Cured and green tyre production use DuckDB-compatible null handling for their manual
  re-barcode filters. Curing staging includes `curingpcr.userid` for that filter.
  SQL discovery reports unsupported functions by name.
- The production KPI library uses single DuckDB queries with engine-supplied shift bounds.
  Converted reports filter each event source directly so discovery can identify its timestamp.
  The curing and green tyre reports declare their `SMARTMESBTP` sources explicitly.
- SMART Scrap and Rework use the configured shift labels and count distinct barcodes across
  their original six breakdowns. Scrap resolves the latest defect area within the queried
  shift window. Discover their `SMARTMESBTP` staging dependencies before enabling them.
  The site configuration binds Scrap to all six of its staged source tables.
- Bead Apex production uses the shift engine's SQL bindings and six declared sources.
  Both production tables and the persistent `MESInterface.dbo.BOM` replica now use CDC-only
  capture. The prior polling replicas were archived. The SmartIIOTQA lookups use keyed polls
  because SQL Server CDC is disabled on them.
- Bead Bundle production uses the shift engine's DuckDB SQL bindings and seven declared sources.
  OldWell uses append-only CDC. AllWell and VIPOBeadWinding use CDC-only change capture.
  KPI totals require complete baselines for mutable replicas.
- Native CDC supports controlled full snapshots with optional retention pruning, bounded
  snapshots, and CDC-only starts. Mutable CDC-only stages change images and marks its
  coverage as partial, including on persistent master tables without timestamps. Append-only
  starts preserve a durable LSN and a coverage boundary.
  Existing staging requires explicit replacement. KPI calculations reject incomplete coverage.
  The dashboard shows **Awaiting baseline** and lists each change-only dependency that needs a
  snapshot before calculation.
- `discover tables kpis` analyzes enabled SQL files and queries read-only SQL Server metadata
  to propose staging entries and KPI source lists. Discoveries default to seven-day raw
  coverage. The command previews by default and applies only reviewed, issue-free plans.
  Use `--kpi` to scope a run and `--metadata` for a compact per-table catalog summary.

## Local operator dashboard

- `main.py dashboard` serves the operator console for replication status, table
  settings, SQL import and editing, discovery, engine scheduling, and filtered saved state.
- Schema discovery lives in the KPI library. Bulk and single-KPI previews show per-table
  dependencies, staging proposals, and KPI SQL issues. Apply rechecks the reviewed catalog
  and configuration changes. Single-KPI previews can resolve configuration independently.
- Discovery offers full snapshot plus CDC, snapshot-only, and CDC-only startup choices for
  unconfigured CDC-capable tables. One-time snapshots publish frozen coverage for shift KPIs.
- Per-table persistence can be chosen in KPI discovery. It removes age-based expiry from the
  shared replica and supports native CDC or scheduled keyed reconciliation for master tables
  without an event timestamp. Timestamped sources can use scheduled rolling polls without
  persistence, even if their SQL Server table has CDC enabled.
- The discovery footer shows Apply blockers and keeps mapping review and Preview accessible
  while users scroll or update startup choices. A ready table can be saved independently
  after using its **Preview table** button while other tables need review. Bulk Apply saves
  KPI bindings.
- Discovery proposes additive column changes to existing replica settings. Polling backfills
  and publishes the expanded projection atomically. Native CDC checks capture coverage and
  requires explicit reinitialization after projection changes. The dashboard flags saved
  columns missing from published staging in the table list, discovery and KPI binding errors.
- Confirmed staging-table deletes remove the YAML entry, disable dependent enabled KPIs, and
  drop the registered DuckDB table and active sync state outside pinned calculations. The owner
  can resume interrupted cleanup from a durable deletion record.
- The DuckDB table list queues individual CDC starts or controlled snapshot baselines and shows
  their status. The replication owner runs them between pinned cycles and archives confirmed
  replacements.
- DuckDB registers compatible new polling tables on sync. **Poll now** bypasses the selected
  table's interval and reports its progress and committed outcome in the table list.
- Staging tables show their retention. **View data** browses committed DuckDB rows by primary
  key with filters, sort direction and version-checked paging during normal or blocked sync.
- The services serialize sync and calculation cycles, coalesce manual requests, and expose
  in-progress status through local IPC. Calculation workers run separate KPIs on one pinned
  staging version. Each configured KPI can run every N scheduled cycles.
- Abandoned calculation leases expire. Timed-out SQL is interrupted, and shutdown checks
  release snapshot and polling work at batch boundaries. Unrelated KPIs keep running while
  a dependency or pending deletion blocks an individual KPI.
- YAML remains the configuration source. The dashboard validates writes, protects stored
  credentials in its configuration view, and requires operator confirmation for CDC snapshots.
- The dashboard defaults to loopback port 8766. Pass `--host` with a specific LAN IPv4
  address to make it reachable over the network. Windows uses an exclusive listener.
- Dashboard saves validate the proposed YAML against the configuration loader before replacing
  the file. Services advertise supported IPC actions, and interval reloads are explicit
  controls. The results browser can read persisted state without legacy results IPC.
- Calculation cycles return their per-KPI error map to the scheduler so a successful worker
  batch reports completion without a post-cycle replication error.
- Every dashboard page shows live replication and calculation status. DuckDB's DB Sources
  tab validates connection edits in the owning YAML fragment and keeps stored credentials
  masked in the editor.
- The dashboard reports idle state separately from the last calculation error. Its resource
  panel shows DuckDB managed buffers and file sizes, RocksDB cache and write-buffer bytes
  and directory size, and the live cycle-local cache footprint.
- Resource monitoring is opt-in per browser. It samples once per minute while enabled.
  Normal service status and sync cycles no longer collect resource measurements.
- The dashboard is branded KPI Engine. Internal IPC remains on loopback.
- `main.py api` serves read-only, paged JSON on a separate HTTP listener and filters saved
  results by KPI, shift and production date. It uses calculation IPC while RocksDB has a
  running owner and can open RocksDB read-only when the owner is stopped.
  Requests can pin a saved result version across pages. Concurrent HTTP requests are bounded.
- The APIs tab controls the results listener through authenticated loopback IPC and shows its
  active address. Query testing previews live SQL Server SELECT statements in bounded batches
  and displays matching saved shift results independently of the public API listener.
- Query testing binds local period datetimes for saved DuckDB KPI SQL and translates supported
  queries to SQL Server. It uses a shared collation for normalized text keys in cross-database joins.
- Query testing can select a SQL Server connection from the qualified databases in a query.
  An explicit source and default database can resolve ambiguous or unqualified names.
