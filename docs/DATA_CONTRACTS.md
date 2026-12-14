# Data contracts

The executable source of truth is under `src/industrial_kpi_engine/models` and
`core/services.py`. Pydantic models reject unknown fields and domain-invalid combinations.

## KPI definition

`KPIDefinition` identifies a KPI/formula version, its enabled state, source tables and relevant
columns, event-time mapping, dimensions, result type, bucket/refresh timing, invalidation dependency,
window, rollup, timeout, accuracy and cache policies, and typed overrides. Finite-window definitions
must declare a nonzero lookback or lookahead.

## Calculation context

`KPICalculationContext` freezes the bucket, calculation time and staging version and injects query,
cache, journal, historical state, calendar, numerical, logging, and metrics services. Tests can supply
small structural test doubles. Time values must be timezone-aware.

## Result

`KPIResult` contains stable KPI/formula identity, plant and dimensions, period/granularity, result
type/value, separate computation state, source and result versions, quality status, calculation time,
and execution metadata. `ValuePresence` distinguishes value (including numeric zero), null, missing,
empty and failed; null-like/failed results cannot carry a value.

## Source change

`SourceChangeEvent` preserves source/capture identity, composite key, operation, old/new row images,
changed columns, old/new event times, binary CDC LSN, idempotency identity, and staging version. The
journal must retain enough information to invalidate both the original and new business buckets.

## Bucket state

`TimeBucketState` is a sparse series record keyed by KPI, formula, dimension, and half-open aware
interval. It separates displayed value, aggregation, incoming, and outgoing states and records source,
state, dirty, and calculation versions/times.

## Service boundaries

Protocols cover `SourceConnector`, `CDCReader`, `StagingStore`, `ChangeJournal`, `QueryExecutor`,
`QueryOptimizer`, `IntermediateCache`, `PersistentStateStore`, `BucketCalculator`,
`DependencyResolver`, `RollupStrategy`, `KPIPlugin`, `ResultPublisher`, and `ResultSink`. Methods state
intent but do not falsely promise Phase 01 infrastructure implementations.

Persisted and transported schemas will receive explicit schema/message versions before adapters are
released. Backward compatibility and migrations are a Phase 02+ responsibility.

