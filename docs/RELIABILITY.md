# Reliability and recovery

The [deployment handoff](DEPLOYMENT_HANDOFF.md) includes setup commands, a recovery matrix,
and the operator procedure for an expired CDC checkpoint.

## Transaction boundaries

Each table applies DuckDB staging changes, old/new journal events, and its LSN checkpoint in one
transaction. A failed table rolls back and other tables continue. The cycle publishes a version
and records unavailable sources. If a process exits between a table commit and cycle publication,
the next sync checks the scope before making those commits available to calculation.

## Restart and outage recovery

| Condition | Engine behavior | Recovery |
| --- | --- | --- |
| The next LSN still exists | Replays from the saved checkpoint in commit-time slices. The table stays out of KPI calculations until it reaches its database's capture fence. | Start DuckDB normally. Each slice commits independently. |
| SQL Server capture stops advancing | Applies captured changes and flags the table if capture exceeds the configured lag limit. | Check SQL Server Agent, capture permissions and source clock. The table becomes eligible after capture recovers. |
| CDC cleanup passed the next LSN | Keeps the last committed replica and records the missing LSN and first available LSN. Dependent KPIs wait. | Use an approved controlled baseline to resume using currently available source rows. Use retained history to investigate or recover the missing interval. |
| Source rows were also purged | A fresh baseline can only copy rows still present. A recovery record remains even after replacement. | Recover from a verified SQL Server backup, archive, or separately retained copy. Without one, rows that were never captured cannot be recovered. |
| DuckDB or RocksDB storage is missing or corrupt | A failed open or invalid state is surfaced. The calculator checks the DuckDB replica identity against its saved state. | Preserve the files and recover explicitly. Restore a compatible pair of backups, or approve a rebuild and state reset. |

Set SQL Server CDC cleanup retention to exceed the longest planned outage plus catch-up time.
The DuckDB retention setting controls local raw staging. `source_retention_hours` states the
upstream event-history guarantee. None of these settings recreates rows that have already been
purged. SQL Server point-in-time restores belong on a separate recovery instance. They require
review for source lineage, capture coverage and clock semantics before any recovered rows are
used to rebuild results. Keep backups of configuration and SQL as well as both stores. For a
coordinated offline backup, stop the calculator and DuckDB, wait for both to stop, then back up
DuckDB and its WAL if present and run `python main.py state-db --calengine backup DESTINATION`.
With DuckDB stopped, `python main.py --status` includes recent CDC gaps and their LSN bounds.
Saved KPIs outside the configured rolling cutoff are not automatically backfilled.

A sync pass uses one DuckDB writer. A large source transaction is never split at an arbitrary
row. It can take longer than a normal pass. If a table read fails or times out, later tables
still get an attempt.

The calculation lease releases on disconnect or inactivity. `ipc.calculation_lease_seconds`
also caps the full cycle at 30 minutes by default. DuckDB interrupts expired queries and waits
for their read transactions to close before syncing again. The calculator checks its lease
before each RocksDB commit.

The scheduled calculator commits its shift results, source version and KPI checkpoint together
in RocksDB. A failed KPI leaves its prior results readable. The older publication path, when
used separately, commits state and outbox entries together and acknowledges after delivery.

## Historical correction

CDC uses LSNs for updates and deletes. The journal retains both row images where the capture
supports them, including changes that move a row between production periods. The scheduled
calculator recomputes shifts within its cutoff. It preserves an already-complete shift when
the cutoff clips its start and both the SQL and schedule are unchanged. When timing changes,
the recalculated production date and shift ID replace the previous result atomically with
the KPI checkpoint. Older results can require a separate
rebuild if late corrections land beyond the cutoff.

## Idempotency and versions

Change identity prevents duplicate application. Formula plus source version reproduces a result.
State and sink compare-and-upsert rules reject older versions. Cache keys include normalized query,
parameters, relevant source versions and semantic configuration; absent proof of freshness is a miss.
No workflow assumes atomicity across DuckDB, RocksDB, Kafka, result databases, and S3.

## Failure modes

- Crash during ingestion: DuckDB transaction rolls back or commits with its checkpoint; replay begins
  from the durable LSN.
- KPI failure: preserve the last result, record the failure, and continue unrelated KPIs.
- Kafka outage: committed state and outbox remain durable; retry with stable message identity.
- Sink retry/reordering: version-aware idempotent upsert cannot overwrite newer data.
- Unsupported SQL translation: fail explicitly or use a separately approved/validated fallback.
- Corrupt or incompatible state: stop affected processing and require a versioned migration/rebuild;
  never reinterpret bytes optimistically.

Verify backup restore and the planned outage horizon on an isolated copy before relying on them
in production.

