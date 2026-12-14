# Architectural decisions

## ADR-001 — Monorepo and src layout

**Decision:** Keep platform, plugins, configuration, tests, deployment, and documentation together;
package platform code from `src`. **Why:** atomic evolution of SDK/contracts and unambiguous imports.
Separate services/repositories were rejected because they add deployment and compatibility overhead
before scale evidence requires it.

## ADR-002 — Strict Pydantic contracts, Protocol service boundaries

**Decision:** Use frozen Pydantic domain models and runtime-checkable structural Protocols. **Why:**
strong validation/serialization without forcing infrastructure inheritance; test doubles stay small.
Concrete placeholder adapters were rejected because they could imply working durability.

## ADR-003 — Explicit trusted plugin marker

**Decision:** Recursively inspect `kpis/*.py` but instantiate only modules exporting `PLUGIN_CLASS`.
**Why:** deterministic intent and one independent file per KPI. Python entry points and arbitrary class
scanning were rejected for the standalone repository's first phase. Import is explicitly trusted, not
a sandbox.

## ADR-004 — Fragmented YAML with narrow environment override surface

**Decision:** Deep-merge named YAML fragments, support `${NAME}` substitution, and expose explicit
operational environment overrides. Store credential environment-variable names rather than secrets.
**Why:** readable component ownership with predictable validation. Implicit conversion of arbitrary
nested environment names was rejected as hard to audit.

## ADR-005 — Dependency groups and constraint lock

**Decision:** Keep the Phase 01 core small; declare infrastructure clients in the `runtime` extra and
quality tools in `dev`. Pin reproducible Phase 01 direct constraints in `requirements-dev.lock`.
**Limitation:** this is not a full transitive, hash-locked multi-platform artifact; adopting `uv.lock`
or equivalent is deferred until a locking tool is selected and all native RocksDB compatibility is
validated.

## ADR-006 — RocksDB binding selection deferred

**Decision:** Retain RocksDB as locked authoritative state technology but do not select/install a
binding in Phase 01. **Why:** Python and target-platform support, atomic batch, WAL, iterator, backup,
and maintenance characteristics require an explicit spike. Faking an adapter would violate the phase
scope and reliability claims.

