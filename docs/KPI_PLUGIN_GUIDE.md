# SQL KPI definitions

Place one read-only DuckDB SELECT in `kpis/` and enable its ID under `calengine.kpis` in
`config/config.yaml`. Set `file` relative to `kpis/` or use a unique filename stem matching
the KPI ID. In older configurations, move the shift query path from `queries` to `file`
and remove the old period overrides, historical calculation options, and KPI `dialect`.
When adapting a SQL Server query, use DuckDB expressions such as `COALESCE(column, 0)`
in place of `ISNULL(column, 0)`. Discovery reports the name of an unsupported function.

Set `cutoff_days` in the KPI entry to override `calengine.cutoff_days`. Each day means 24
elapsed hours. SQL bindings are clipped to the rolling window and staged coverage, so the
oldest and current shifts can return partial results. RocksDB records the queried bounds
in `data_from` and `data_before`.

Declare every table under `sources` as `[source_id, database, schema_name, source_table]`,
including tables in nested queries. Use database-qualified names across staged databases.
Filter events with `event_time >= :period_start AND event_time < :period_end`.
Put that filter directly on each physical event table in a union so discovery can identify
the timestamp column for each staged source. Leave lookup tables outside the shift filter.
Include columns referenced in filters and joins in staging. After applying a new column
to an existing polled table, restart DuckDB and wait for the column to appear in the
published schema before recalculating the KPI.

The service supplies `:period_label_date` as the production date and `:period_shift` as the
configured shift name. `:kpi_id` and `:source_staging_version` are also available.
Use a literal shift label if an older query references `:period_grain`. DuckDB period
bindings default to local timestamps. Set `boundary_type: timestamptz` for zoned timestamps.

Eligible subqueries can share cached Arrow data when bindings and staged dependencies match.
`state_columns` can store computation state alongside result values. Bump `formula_version`
when changing the formula.

Keep shift IDs stable when editing the schedule. After restarting DuckDB and Calengine,
each enabled KPI recalculates its own rolling window using the new schedule. A recalculated
shift replaces saved results for the same KPI, formula version, production date, and shift
ID, including a result stored under an old start time. Earlier shifts stay readable under
their original production date and timestamps. Inspect results with
`state-db --calengine history KPI_ID --category variable_shift --latest`.
When older saves include several results for the same shift, the dashboard and results
API prefer a complete result, using the widest queried interval when all copies are partial.

The Bead Apex KPI sums `TotalQuantity` for the scheduled shift. Both production tables
use `SyncTime` as the event timestamp. Stage those tables and the declared BOM, item,
category and unit lookups before running the KPI. The four output breakdowns overlap.
Use `Production` for overall totals rather than adding all breakdowns together.

The site configuration uses native CDC from the latest captured log position on both Bead
Apex production tables and BOM. The three SmartIIOTQA lookup tables use keyed polling because
SQL Server CDC is disabled on them. Full Bead Apex totals require complete CDC baselines.

`beadbundle_production` combines the AllWell, OldWell and VIPOBeadWinding production tables
using `SyncTime` and the Bead Bundle category. It shares the BOM, item, category and unit
lookups with Bead Apex. OldWell collects new rows through append-only CDC. AllWell and
VIPOBeadWinding collect changes after their starting LSNs. Bead Bundle totals require complete
baselines for its mutable CDC replicas and enough OldWell coverage for the KPI cutoff.

The migrated production reports use the configured shift calendar and retain their metric
breakdowns. Before enabling a report, run **Discover source tables** in the KPI library and
review the required staging settings. The curing and green tyre reports use the
`primary-production` SQL Server connection for the `SMARTMESBTP` catalog.

`smart_rework` counts distinct barcodes from visual inspection status 4.
`smart_scrap` counts distinct barcodes from visual inspection and curing NCM status 5.
Apply the KPI source bindings in discovery even when all six staging tables already exist.
Scrap uses the latest defect area per barcode within the queried shift window and keeps
each record's machine, SKU and reason. Use `Rework` or `Scrap` for the shift total.
The five detailed breakdowns overlap.

In **KPI library**, run **Discover source tables** for each report. The event columns
are `PCRVisualInspection.dtandTime` and, for Scrap, `CuringNCM.dtandtime`. Stage the
defect, recipe, and work-centre lookup tables as persistent if they have no event
timestamp. Enable the KPIs after the dependencies have committed coverage.
