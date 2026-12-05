# Report draft: leases, claims and conflicts (workstream D)

Draft of the Phase 2 report sections workstream D owns (Phase 2 plan, Section 2 D):
- the lease and reservation design;
- conflict detection and resolution, with its justification and limits (spec p. 3);
- the consistency model for resources and leases;
- the measurements.

Code:
- `crates/incident/src/claims.rs` (the plans), `crates/incident/src/state.rs` (apply, queries, catch-up);
- `crates/proto/src/domain.rs` (types);
- `crates/client/src/middleware.rs` (speculative claims);
- `crates/loadgen` (workload, demo step 9), `analysis/phase2_claims.py`, `experiments/sweeps/conflict.toml`.

Decisions: DL-089 (Youssef's design), DL-090 (as integrated and reviewed). Reference: `docs/workstream-d-phase2.md`.

## 1. Leases and reservations

The spec asks that "resources and response tasks should be claimable through a time-limited lease or reservation" (p. 3). A client claims either of two items:
- `units` of a resource offer (`ClaimResource`);
- the response task of an open incident (`ClaimTask`): the responsibility for responding, one responder at a time.

The answer is a lease, with:
- its holder;
- the item's owner;
- the units;
- an expiry, never past the item's own.

The holder may renew or release it. The item's owner resolves conflicts.

Claims take the Phase 1 write path unchanged: multicast, executor elected by MWBE, plan, version check at the coordinator, commit, apply on all three nodes. Two choices make that path safe for claims:
- **A resource lease is a hold on the resource.** Phase 1 already keeps `capacity == available + Σ holds.units` for the units that assignments hold. A lease's units are one more hold, with the lease's id. The planner therefore never gives leased units to an incident, and a lease's units come back at its expiry exactly as an assignment's do.
- **Every claim writes its item.** The coordinator commits a plan only if everything it read is still at the version it saw (invariant I3). A resource claim writes the resource, and a task claim writes the incident, unchanged. So of two claims planned against the same state, the second is stale; the executor plans it again and it sees the first. Leases also have their own versions, so renewals, releases and resolutions of one lease are ordered.

**Time.** A lease is timed and judged at the plan's time: the request's timestamp kept within 5 s of the committed clients' clock (DL-072), as holds are. A client with a fast clock gains at most those 5 s. Queries judge leases at the same kind of time, so a query and a plan agree even when few requests are committed and the committed clock lags real time. The demo found this case.

## 2. Conflicts: detection and resolution

The problem the spec poses: "two disconnected or delayed clients believe they have claimed the same resource". The answer depends on what each client knew.

| Claims | What happens | Why |
|---|---|---|
| Both online | The first committed wins; the second is refused at once. | Both acted on current state; the log orders them. No conflict state is needed. |
| One delayed | The same, by commit order. A claim planned before the other committed is stale at the coordinator and planned again. | Delay changes only the order. |
| One offline, item still free | Granted, even if the item changed meanwhile. | Nothing was promised twice: reconciled automatically. |
| One offline, item taken by a lease it could not have seen | Both leases move into `Reconciling`, each naming the other. | Both clients acted in good faith on what they knew; the system cannot know who should have it. |
| One offline, item taken by what it had seen, by its own lease, or by assignments | Refused on reconnection. | Not a conflict it was unaware of; dispatch for an emergency keeps its units. |
| Both offline | The first to reconnect is granted; the second makes the pair. | As above. |

**How a claim made offline is labelled.** While its link is down, a client queues a claim as speculative, carrying the version of the item in its cache: the log position of the item's last write. Each lease records the log position that granted it, so the cloud can tell whether the client could have seen the lease it collides with. The client learns the outcome on reconnection, as a `reconciling` or `speculative_refused` conflict in its log.

**`Reconciling`** is the "clearly visible reconciliation state" of p. 3:
- Both claimants are recorded and shown to any client that asks (`Query::Claims(item)`, `Query::Lease`).
- Pairs are also in the catch-up read, so clients' caches show them.
- Nothing contradictory is accepted silently: the resource holds what the larger of the two claims needs, not both, so no unit is given twice.

A pair ends:
- when the item's owner decides (`ResolveReconciling`);
- or when either claimant releases, and the other gets the item;
- or at expiry. The later lease never outlives the earlier one, and a lease in a pair cannot be renewed, so a pair cannot outlast its first claim.

Our owners keep the earlier claim, which acted on the state as it was.

**Justification.** The alternatives the spec lists include version vectors and quorum-like confirmation. We chose the cloud's log position as the version (plan decision 10) because claims are committed writes: the log already orders them, and the coordinator already checks versions. This gives online claims linearizability at no extra cost. It also gives offline claims a precise rule: they contest only what they could not have seen. Version vectors, which the client keeps for peers' offline changes (DL-087), would add nothing here, since every claim reaches the cloud before it is granted.

**Limits:**
- A pair has two claimants; a third speculative claim is refused rather than reconciled three ways.
- Tasks can be claimed only while their incident is open (the planning snapshot holds only open incidents, DL-058). A task lease granted before then stays valid when the planner dispatches resources: it is the responsibility for the response, not the units.
- The client is trusted to report the version it saw, as it is trusted with its timestamps.
- If the owner is offline, a pair waits or expires.
- The catch-up lists a lease as last written, so a released lease may linger in a client's cache until its expiry.

## 3. Consistency model: resources and leases

- **Committed state.** Incidents, resources, holds and leases are one replicated state machine. Every node applies the same entries in the same order and holds the same state at the same log position (Phase 1).
- **Online claims and operations on leases are linearizable.** Each commits only if what it read is current, so the history is equivalent to the log order, and a granted lease holds units no other committed lease or assignment holds.
- **Reads** are answered from one node's applied state at the asker's time (DL-019), so they may be slightly behind. A client that needs its own write uses the write's answer, which comes from the commit.
- **Speculative claims** are the one place the system accepts a decision made against stale state. It accepts it only as a bounded, visible `Reconciling` pair, or refuses it.

## 4. Results

Emulated lab (DL-077), sweep `experiments/sweeps/conflict.toml`, 5 seeds, 35 runs; summary `results/summary/conflict/conflict.md`, figure `conflict.png`.
- The load: 400 ops/s, a fifth of them claims (about 60 claims and 20 task claims a second), 10 s leases.
- Clients go offline for 10 s about every 20 s.
- Two series:
  - claim contention: 2, 8 and 32 target items, half the processes going offline;
  - the share of processes going offline: 0–100%, at 8 targets.

| Configuration | Online refused: item held | Online planned again (stale) | Speculative into `Reconciling` | Speculative granted though changed | Claim latency p50 / p95 |
|---|---|---|---|---|---|
| 2 targets, half offline | 77% | 0.9% | 12% | 3% | 12.9 / 20.6 ms |
| 8 targets, half offline | 61% | 1.0% | 26% | 8% | 12.9 / 20.7 ms |
| 32 targets, half offline | 34% | 0.7% | 31% | 18% | 13.0 / 20.6 ms |
| 8 targets, none offline | 73% | 0.9% | - | - | 12.9 / 20.6 ms |
| 8 targets, all offline | 51% | 0.8% | 23% | 8% | 13.0 / 20.6 ms |

- **A claim costs one commit,** 13 ms at the median, however contended the item and however many claimants are offline.
- **The race is rare and cheap.** Two claims planned against the same version, with the second planned again, are about 1% of online claims. Most refusals are of items already held when the claim was planned, by an earlier lease or, for a resource, an incident's assignment (the targets are ordinary offers, and the refusal does not say which): users claim what looked free in a cache up to 2 s old. Either way the claim is refused, with no conflict state.
- **Conflicts by type.** With more targets, contention is lower: fewer online claims are refused, and more claims made offline are granted although their item changed (reconciled automatically).
  - About a quarter of speculative claims, 12–31%, met a lease they could not have seen and moved into `Reconciling`.
  - The rest were refused, because what they had seen, assignments or a pair held the item, or because the item was no longer claimable.
  - With 2 targets, more claims found the item already in a pair, which a third claimant may not join.
- **Time in `Reconciling`.** 7,463 pairs:
  - 65% left by the owner's decision, at a median of 2.4–3.0 s: the owners' 2 s period plus the cache's 2 s sync, which a real owner would replace with a notification.
  - 32% ended at expiry, at a median of 2.8–6.8 s, since the later lease ends with the earlier one. Owners cannot decide while offline: 42% of pairs ended this way when every process went offline.
  - 3% ended by a release.
- **Safety** is shown by the tests, not by the sweep. They check after every commit that no unit is given twice, including over 60 random interleavings (Section 5). The sweep does not check the nodes' state.

## 5. Test plan additions (workstream D)

- **Unit and model tests** (`crates/incident/tests/claims.rs`, 29 tests, against a stand-in coordinator that rejects stale plans and plans them again):
  - two claims under every ordering, for resources and tasks;
  - each way out of `Reconciling`;
  - what a speculative claim may contest;
  - the lagging and the fast clock;
  - a late task renewal after another user's claim;
  - leases in the catch-up;
  - pruning;
  - 60 random interleavings of 120 claims, renewals, releases and resolutions planned against old snapshots, checked after every commit for units given twice. Removing the version check from a claim makes three of these tests fail.
- **End to end** (`crates/node/tests/phase2_localhost.rs`): the demo scenario against three real nodes.
- **Demo step 9** (`rm-loadgen conflict`).

## 6. Contribution

- Youssef Badawy: the claim operations, lease type and conflict policy, with tests for each ordering of two claims (DL-089).
- Abdallah Afifi, at integration (DL-090):
  - leases as holds, every claim writing its item, versioned leases;
  - task claims, `granted_at` and the rule on what a speculative claim may contest;
  - speculative claims in the client, leases in the catch-up;
  - the workload, sweep, analysis and demo step.
