# Permanent repository instructions

Inspect the existing implementation, relevant documentation, and `DEVELOPMENT_STATUS.md` before every
change. Extend valid code rather than replacing it wholesale. Update documentation and status in the
same phase as implementation.

## Locked architecture

- Keep a standalone Python monorepo and a proper `src` package layout.
- Run natively on Windows and Linux. Install Python packages through pip and external services
  from official native distributions with their required runtimes. Do not use Docker, Git,
  GitHub, CI/CD, or deployment infrastructure. Keep Git-specific configuration and ignore files
  out of the project. Do not initialize repositories or create commits.
- Define each KPI in SQL under `kpis/`, with optional per-period SQL variants configured in YAML.
  Isolate KPI failures. Reuse shared datasets only when their bindings and lineage match.
- MSSQL is source of truth; native CDC identifies changes by LSN. Production timestamps determine
  business buckets but must never be the sole change cursor.
- Apply staging mutations, durable old/new journal records, and ingestion checkpoint atomically in
  DuckDB. Never advance checkpoints before their associated durable commit.
- Require a controlled, CDC-drained snapshot unless an exact online handoff can be demonstrated.
  Publish CDC cycle versions for the complete registered scope and retain journal history.
- Use DuckDB for analytical SQL, SQLGlot for SQL intelligence, Arrow for columnar exchange, RocksDB
  for authoritative state/outbox metadata, bounded workers/caches, and Kafka only as publication and
  replay—not intermediate state.
- Run replication and calculation as independent services. Replication owns the staging database.
  Calculation submits SQL through authenticated loopback IPC on a pinned staging version. Reject
  unverified dialect changes. Compilation fingerprints do not establish result-cache validity.
- Cache keys must include actual bindings and pinned source versions. Use journal proofs for
  granular reuse only when mutation provenance is complete. Avoid unversioned writes to staged
  source tables. Treat cache misses and recoverable cache failures as normal execution paths.
- Internal buckets are half-open and boundary-aware. Preserve sparse typed bucket and multi-period
  states. Display values and mergeable computation states are distinct.
- Pin one staging version per calculation cycle and clear intermediate data at the end of the
  cycle. Use per-KPI checkpoints and explicit aggregation state. Configure source mappings and
  confirm raw coverage before enabling KPIs.
- Use RocksDB raw mode with the versioned typed codec. Sync authoritative batches and keep KPI
  states, dirty markers, checkpoints, and outbox updates atomic. Give plugins scoped reads and
  custom caches. Never use TTL for authoritative state or repair a corrupt store automatically.
- Historical correction supports independent, finite-window, sequential-until-convergence, and
  global/custom propagation. Never assume additivity or immutability.
- Cross-system workflows must be replayable and idempotent. Reject stale versions and never publish
  an unvalidated result as successful.
- Deliver yearly, monthly, finalized shift, and variable shift results to their respective
  Kafka topics. Acknowledge the outbox after the Kafka transaction commits.
- Keep site settings in `config/config.yaml`. Require explicit operator action for a full CDC
  baseline, staged replacement, and destination table creation.
- Finalize a production date once and supersede its variable shift records in the same KPI
  commit. Stable month and year SQL ends at the start of the variable window.
- Rolling polls reconcile a bounded source window by verified key. Commit the staged changes
  and coverage together. Keep poll metadata separate from native CDC checkpoints.

## Engineering rules

Use Python 3.11+ type annotations, dependency injection, deterministic serialization, structured
logging, explicit exceptions and transaction boundaries. Validate identifiers; parameterize values.
Keep exact integer/decimal semantics unless an approximation policy explicitly allows otherwise.
Avoid unbounded concurrency or memory and aggressive floating-point optimization. Never hardcode
secrets or include databases, logs, checkpoints, generated data, or industrial records in releases.

Do not create test files or mock tests, or execute automated tests. Keep documentation to essential
usage and status updates. Focus on a functional standalone V1.

Do not introduce Spark, Flink, Databricks, Kubernetes, Redis, Calcite, Rust, or a major new
infrastructure dependency without a recorded decision showing why the locked stack is insufficient.

