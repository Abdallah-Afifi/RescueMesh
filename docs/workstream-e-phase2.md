# Workstream E – Phase 2 implementation handoff

Owner: Sara Faheem. Scope: offline client support, deterministic Phase 2 workload, and offline/reconciliation measurements.

## Implemented in this branch

- `crates/client/src/offline.rs`: durable JSON outbox (atomic temp-file replacement), process-level offline switch, stable original request IDs, expiry filtering, version-vector comparison/merge, and a reconnect coordinator.
- `crates/proto/src/event.rs`: Phase 2 event kinds for offline sessions, reconciliation, presence/discovery, P2P, pending peer delivery and conflicts.
- `analysis/phase2_offline.py`: standalone JSONL analyzer producing CSV and Markdown metrics for reconciliation delay, replayed changes, peer updates, pending retention/drop counts and conflicts.
- `analysis/test_phase2_offline.py`: test fixture for the offline analysis pipeline.
- `experiments/sweeps/offline.toml`: five-seed Phase 2 sweep matrix for offline duration and update rate.

## Reconnect contract

`OfflineManager::reconnect` executes in this order:

1. Replay outbox entries using their unchanged `req_id` (idempotency belongs to the cloud request table).
2. Fetch committed changes for the subscribed zones since the last cloud sequence.
3. Retrieve pending peer updates.
4. Compare per-origin version vectors. A causally newer remote copy is applied; an older/equal remote copy does not overwrite local state; concurrent copies are passed to `surface_conflict`.
5. Clear the outbox only after all adapter calls succeed and emit one `reconciled` event.

Expired local entries are discarded and counted. If a backend operation fails, the method returns an error and leaves the durable outbox intact so reconnect can be retried.

## Integration boundary – requires the other owners' Phase 2 interfaces

The supplied repository snapshot is still the Phase 1 codebase: `proto::Query` has no `ChangesSince`, no peer crate or pending-delivery API exists, and `rm-loadgen` has no Phase 2 workload controls. These are owned by A and B in the phase plan. This branch therefore provides `ReconnectBackend`, a compile-time adapter boundary, rather than inventing incompatible wire variants or pretending cloud/P2P end-to-end calls already work.

When A merges `ChangesSince`, implement `ReconnectBackend::changes_since` against that query and handle a truncated response by paging until the requested zone cursor is current. When B merges peer pending delivery, implement `take_pending_peer_updates`. Connect the same offline flag to B's peer middleware so the switch drops both cloud and peer traffic. The `offline.toml` is intentionally marked as a design matrix: the current Phase 1 runner does not parse `[phase2]` and must not be used to claim a live Phase 2 sweep until loadgen/runner support is merged.

## Run the checks

```bash
cargo fmt --all
cargo test -p client
cargo test --workspace
python -m pytest analysis/test_phase2_offline.py
```

This environment did not have Cargo installed, so Rust formatting/build/tests could not be executed when this handoff was assembled. Run the commands above in the team's Rust environment before merging.

## Offline policy represented by this implementation

- While disconnected, selected operations are persisted locally with their original request IDs. The caller marks operations speculative where the Phase 2 policy requires it.
- Reports with new IDs and owner-authored resource changes can be queued; claims on another owner's resource/task must be marked speculative by the caller.
- Pending updates must have an expiry/TTL. The pending peer queue limit `R` is enforced by workstream B; the offline manager drops already-expired updates at reconnect.
- A concurrent version-vector update is never silently overwritten; the backend must surface it as a conflict/reconciliation item.
- This is best-effort offline support, not a claim that a disconnected client can authoritatively reserve shared resources.

## Workload and measurements still requiring shared integration

The TOML records the required experimental dimensions: offline duration, update rate, presence churn, discovery query rate, P2P subscribers and conflict rate. The current Phase 1 `UserGen` only generates incident/resource/query operations; it cannot safely issue Phase 2 operations until A/C/D publish the shared protocol types. Do not silently substitute ordinary Phase 1 operations for presence, discovery, peer or claim events.
