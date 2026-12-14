# Architecture

MSSQL remains the source of truth. The replication service owns DuckDB staging, applying
native CDC or keyed polling with transactional change tracking and checkpoints or coverage.

The calculation service pins one committed staging version through authenticated loopback IPC.
It queries DuckDB for shifts that intersect each KPI's trailing window of `cutoff_days * 24`
hours, using the service default if the KPI has no override. Shift queries use half-open time
bounds and bounded workers. Replication shares a bounded Arrow subquery cache
during the lease and releases it when the cycle ends. Cache reuse requires matching SQL
semantics, actual bindings, and source versions.

RocksDB commits each KPI's typed shift results and checkpoint together. A KPI failure leaves
its previous results available. Shifts outside the window retain their last recorded results.

