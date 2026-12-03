# Sara – RescueMesh Phase 2 handoff

This archive is the complete supplied RescueMesh repository with Sara's Workstream E Phase 2 additions overlaid.

## Added/changed files

- `crates/client/src/offline.rs` – durable outbox, offline process switch, version vectors, reconnect adapter and unit tests.
- `crates/client/src/lib.rs` – exports the offline module.
- `crates/client/src/middleware.rs` – allows attaching the offline manager; write requests are queued while offline and reads explicitly report that the caller must use its local cache.
- `crates/proto/src/event.rs` – adds Phase 2 event kinds.
- `analysis/phase2_offline.py` and `analysis/test_phase2_offline.py` – offline metrics pipeline and test.
- `experiments/sweeps/offline.toml` – proposed five-seed offline sweep matrix.
- `docs/workstream-e-phase2.md` – implementation notes, policy and integration boundaries.

## Important status

The uploaded repository snapshot is the Phase 1 codebase. Workstream A's `ChangesSince` wire/query API and workstream B's peer pending-delivery API are not present in it. The reconnect adapter is intentionally an interface for those owners to implement; this archive does not claim end-to-end reconnection against a cloud cluster or peer network is complete. The offline sweep TOML is a design matrix and is not yet executable by the Phase 1 `run_sweep.py` runner. The Phase 2 presence/discovery/P2P/claim workload generators must be connected after A/C/D publish their shared types.

Python analysis test: `python -m pytest -q analysis/test_phase2_offline.py` (passed when packaged).

Rust checks could not be run in the packaging environment because Cargo is not installed. Before pushing, run `cargo fmt --all`, `cargo test -p client`, and `cargo test --workspace` in the team's Rust environment, then resolve any compiler/test failures.
