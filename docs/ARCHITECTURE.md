# KPI Calc service architecture

[Open the full-size data flow diagram](kpi-calc-architecture.png)

[Open the left-to-right UML diagram and poster in HTML](kpi-calc-uml.html)

KPI Calc reads production events and reference tables from SQL Server, maintains a local
copy in DuckDB, and runs SQL KPIs for configured shifts. It saves the results in RocksDB
so applications can read them even between calculation cycles. The operator dashboard
and the consumer API run as separate processes.

## Service ownership and communication

| Process | Owns | Communicates over |
| --- | --- | --- |
| SQL Server (plant systems) | Original event and master tables, native CDC capture instances | Read-only ODBC connections from replication. Metadata discovery and query preview also use configured source connections. |
| DuckDB replication (`duckdb`) | Staging file, table projections, CDC checkpoints, change journal, poll coverage and the calculation lease | ODBC to SQL Server. Authenticated loopback IPC for status, table browsing, sync requests and pinned analytical queries. |
| Calculation engine (`calengine`) | KPI schedule, worker pool, RocksDB writes and per-KPI checkpoints | Authenticated loopback IPC to DuckDB. Provides status, force-calculate and saved-result IPC to local callers. |
| Operator dashboard (`dashboard`) | Configuration and operational controls | Browser HTTP to the dashboard. Validated YAML writes, metadata discovery and authenticated loopback IPC to the service owners. |
| Data API (`api`) | Read-only HTTP JSON, access scopes and request limits | Bearer tokens on data endpoints. Loopback IPC to the owning service. Saved results can be read directly in RocksDB read-only mode when the calculator is stopped. |

The services run natively from the same Python repository. `config/config.yaml` defines
connections, table mappings, shifts, and service settings. `kpis/` holds KPI SQL. The
dashboard can edit configuration and SQL or operators can edit the files directly.
Calendar and some service settings require owner restarts. See [deployment handoff](DEPLOYMENT_HANDOFF.md)
for the lifecycle and restart rules.

## Ingestion and table configuration

Discovery parses a KPI with SQLGlot, traces tables and columns through its query scopes,
and reads SQL Server catalog metadata. It proposes a source ID, database, schema, table,
verified key, required columns, timestamp and capture settings as applicable. The operator
reviews the proposal before saving it. An existing table can gain columns when a new KPI
needs them. Polling can republish an expanded projection on a new reconciliation. Native
CDC requires a capture instance that covers the expanded projection and a new controlled
baseline to publish it.

### Polling

| Stream | What SQL Server returns | What DuckDB commits |
| --- | --- | --- |
| Full reference poll | A full scan of the selected columns. A master table without a datetime column can use `poll_full: true` and a verified key. | A keyed reconciliation of the retained projection. New and changed rows are applied and missing keys are deleted. A persistent table has no age-based expiry. |
| Rolling timestamp poll | Selected columns for the configured production-day window, bounded by the event timestamp and an exclusive upper bound. | A keyed reconciliation within the queried window and local expiry outside the retained window. Coverage and poll metadata commit with the changes. |

The first poll fills the configured scope. Follow-up polls read that scope again to
detect changes and deletes by key. The key identifies rows. For rolling polls, the
event timestamp controls what the source query reads. The interval is per table and
**Poll now** can bypass the next due time. A poll represents rows visible to that scan.
Transient source rows that appear and disappear between scans require CDC or another
history source.

### Native CDC and startup choices

| Choice | Initial data and cursor | What follows |
| --- | --- | --- |
| Initial snapshot + continuous CDC | Copy from the source table. A retention-bounded snapshot selects the production-day window. An explicitly full snapshot can scan all rows and prune to retention before publication. A persistent master can keep its full projection. Publish the data and verified starting LSN together. | Apply retained change images in LSN order. The controlled handoff requires a quiet source write window and drained CDC. If captured changes cross the fence, publication fails. |
| Initial snapshot only | Copy one consistent source snapshot with SQL Server snapshot isolation. | Publish frozen coverage. The table does not follow CDC or polls, and queries are bounded by the coverage from that snapshot. |
| Continuous CDC only | Start at the latest captured LSN and stage subsequent change images. Existing unchanged rows remain outside the replica. | A mutable replica is marked changes-only and cannot serve complete KPI totals. The append-only variant can serve KPI windows that fall fully inside verified coverage and rejects updates or deletes. |

In normal CDC operation, the service samples a high-water LSN per source/database on
each pass. A table resumes from the first LSN after its durable checkpoint. It verifies
the readable interval and applies inserts, update images and deletes against its
verified key. Catch-up is bounded by commit-time slices where possible. A single source
transaction stays intact. Event timestamps determine business periods and local retention.
The CDC cursor is the LSN, so a correction to an older event can still arrive as a new
change.

SQL Server CDC retention, source table history and DuckDB raw retention are separate.
If cleanup removed the next LSN, the engine records a retention gap and excludes that
table from dependent KPIs. A replacement baseline can only copy source rows that still
exist. Recovery of purged rows requires another retained copy. The current snapshot-to-CDC
mode requires a confirmed write pause on the affected source scope. For a continuously
written table, a timestamp poll can supply a retained window while exact online CDC
bootstrap remains unsupported. See [reliability and recovery](RELIABILITY.md).

## Independent table commits and published versions

The replication loop takes a single writer gate. It prepares and attempts CDC tables
and due polling tables individually. Each successful table transaction commits its
staged rows, applicable old/new journal records, and either its LSN checkpoint or its
poll coverage. A failed table rolls back the uncommitted attempt, reports its error,
and leaves other tables eligible to continue. Recoverable failures retry in later
passes. An invalid capture or expired LSN can require operator action. A slow table
can delay later tables in the same pass because they share the writer.

After the pass, replication publishes a staging version with the table error map.
An interrupted pass can leave committed tables ahead of the last publication. The
next pass validates the scope before publishing those commits. The lease offered to
Calengine includes that version, the DuckDB replica identity, table coverage and
source errors. A healthy KPI can run on a degraded publication if all its own
dependencies are available.

## Calculation queue, workers and shift boundaries

1. **Schedule.** The scheduler reloads enabled definitions and SQL between cycles.
   The engine interval controls regular cycles. `every_n_cycles` controls when each KPI
   is due. Manual requests can queue a KPI or the full enabled set. A cycle finishes
   before the next starts.
2. **Pin.** Calengine acquires a version lease through authenticated loopback IPC.
   The DuckDB owner keeps the replication writer gate for the lease, so staging stays
   stable across worker queries. Lease expiry or disconnect interrupts active SQL and
   releases the gate after readers close.
3. **Dispatch.** The in-process queue submits up to the configured worker count.
   Each slot takes another KPI as soon as it becomes free. A worker owns one KPI job
   at a time and reads that KPI's shifts in sequence. The dashboard shows pending,
   in progress, done, blocked, awaiting baseline and failed states.
4. **Bound the reads.** Each KPI chooses an as-of time from the pinned clock and the
   earliest available dependency cutoff. It queries the shifts that intersect its
   trailing `cutoff_days * 24` hours. Partial coverage can block a job. The oldest
   and current shifts can be clipped. Each SQL request binds an inclusive
   `:period_start` and exclusive `:period_end`, plus the production-date and shift
   labels when needed. The calendar owns overnight shift labels and their production dates.
5. **Execute and publish.** DuckDB binds one read-only SQL query to registered staged
   sources, validates the declared dependencies and executes it. Calengine commits
   that KPI's results after its shift work succeeds. A failure leaves previous
   results readable and the worker slot becomes available to another KPI.

## Calculation cache

Within a lease, the DuckDB owner keeps a bounded in-memory Arrow cache shared across
workers. SQL analysis identifies eligible independent CTEs and derived queries. A
cache key includes normalized SQL, actual bound values, relevant pinned source
versions and execution context. The same subquery with different shift bounds is a
different entry. On a hit, the engine registers the Arrow data as a temporary input
and checks that substitution preserves the schema. Concurrent identical misses can
share one materialization. An ineligible query, cache miss, capacity limit or
recoverable cache error falls back to normal SQL execution as appropriate.

Replicated source rows live in DuckDB. Intermediate results in this cache are
discarded when the lease closes. The scheduled shift path does not persist that cache
across cycles. A compiled SQL plan describes how to run a query. Cache reuse
separately checks the bindings and source versions.

## Durable shift results in RocksDB

RocksDB stores typed result rows and their metadata. The logical slot includes the
KPI, formula version, production date and stable shift ID. Each KPI commits its
affected shifts and checkpoint in one synchronous batch. The saved record carries
queried bounds, calculation time, staging lineage and source version. Within the
calculation window, recomputing a shift replaces the corresponding result, including
when shift start times change. An older shift outside the cutoff keeps its last
saved result. A failed worker cannot publish a partial set of that KPI's shifts.

The active scheduler writes shift results. Legacy result categories can still be
read through the state CLI. Month and year calculations and Kafka publication are
outside the active scheduled data flow.

## API, dashboard and downstream reads

- **Saved results.** `GET /api/v1/results` filters by KPI, production date or date range,
  and shift. While Calengine owns RocksDB, the API reads through its loopback IPC.
  When Calengine is stopped, the API can read the existing store in read-only mode.
  Requests read saved state. They do not queue a calculation.
- **Version-checked pagination.** The results API returns up to 1,000 rows per page,
  subject to the response row-data cap. It provides `total_rows`, `returned_rows`,
  `next_offset` and `result_version`. Follow-up requests keep the same filters and
  version. If a newer commit replaces that version between requests, HTTP 409
  instructs the client to restart at offset zero.
- **Raw inspection.** A token with DuckDB scope can list registered tables and
  page through committed rows via the DuckDB owner. Raw pages also check their
  staging version. The operator dashboard has its own table and KPI result browsers.
- **Operational controls.** The dashboard shows service and table progress, manages
  baseline and poll requests, loads KPI definitions, and controls calculation cadence
  and the API listener. Consumer bearer-token scopes cover KPI data, DuckDB data or
  both. The dashboard has no operator login and should be reachable only by
  trusted operators. See [API usage and configuration](../README.md).

## Example row to API trace

Suppose a production record for Shift B gets its quantity corrected. SQL Server
captures the update at a new LSN. Replication reads the before and after images,
applies the corrected row by key, and commits the journal and checkpoint at the same
time. If that transaction fails, the service can retry it from the committed LSN.

When the KPI is due, Calengine pins the published version. The worker runs the
Shift B query only if that shift is inside the KPI's rolling window and every declared
table covers the queried interval. Another KPI can reuse a matching intermediate
dataset inside the same lease. After its shift queries succeed, the worker replaces
the saved Shift B result and advances its RocksDB checkpoint in one batch.

A dashboard card or API client then reads the saved Shift B result. Its queried start,
end and version show which window and staged data produced the answer. Each KPI can
commit independently during a cycle. A consumer can therefore see a newer result for
one KPI while another is still running or blocked.

## Implementation references

| Layer | Source |
| --- | --- |
| Source registration and discovery | [KPI discovery](../src/industrial_kpi_engine/ingestion/kpi_discovery.py) |
| Per-table apply and publication | [Synchronization manager](../src/industrial_kpi_engine/ingestion/synchronization_manager.py), [CDC apply](../src/industrial_kpi_engine/ingestion/cdc_sync.py), [keyed polls](../src/industrial_kpi_engine/ingestion/window_poll.py) |
| Lease, SQL and workers | [Replication service](../src/industrial_kpi_engine/replication_service.py), [Calengine](../src/industrial_kpi_engine/computation/sql_cycle.py), [subquery cache](../src/industrial_kpi_engine/cache_engine/subquery_cache.py) |
| Results and access | [State store](../src/industrial_kpi_engine/state_engine/state_store.py), [data API](../src/industrial_kpi_engine/results_api.py), [operator dashboard](../src/industrial_kpi_engine/dashboard.py) |

