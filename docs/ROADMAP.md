# Roadmap

1. **Phase 01 — foundation (complete):** package, configuration, immutable contracts, service
   protocols, SDK context, trusted plugin discovery, logging, CLI/startup, tests, CI, and
   architecture memory.
2. **Phase 02 — MSSQL connectivity and discovery:** pooled reads, catalogs, CDC metadata, source
   registry, and type mapping.
3. **Phase 03 — DuckDB staging:** schema creation, migrations, and snapshot loading.
4. **Phase 04 — CDC synchronization:** snapshot high-water coordination, Arrow batches,
   transactional staging, journal and checkpoint updates, retention and schema drift detection,
   and crash/replay tests.

Later work, pending phase assignment:

- **State and buckets:** choose/validate RocksDB binding; key encoding, atomic batches,
   half-open timezone/shift calendar, dirty queue, four invalidation types, convergence, and recovery.
- **Computation SDK:** DuckDB executor, SQLGlot analysis/translation/fingerprints,
   cache policy/versioning/bounds, plugin executor isolation/timeouts, and accuracy reference tests.
- **Rollups and scheduling:** typed state merge strategies, shift/day/month/year matrices,
   bounded APScheduler cycles, checkpoints, observability, and load benchmarks.
- **Publication and sinks:** RocksDB outbox, versioned Kafka schemas/topics/DLQ,
   destination upserts, append-versioned S3 Parquet/manifests, and outage/reordering tests.
- **API and operations:** FastAPI control/status surface, native Prometheus/Grafana, local fixtures,
  security hardening, capacity/performance validation, and runbooks.

Each phase must preserve formula/source reproducibility and update all repository memory documents.

