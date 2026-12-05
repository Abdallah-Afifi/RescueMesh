# Workstream D, Phase 2: claims, leases and conflicts

Owner: Youssef Badawy. Scope (Phase 2 plan, workstream D): the claim operations and leases, the conflict policy (decision 8), the `Reconciling` state, their tests and measurements.

Youssef built the first version: the claim, renew, release and resolve operations, the lease type, the policy for online and speculative claims, and tests for each ordering of two claims (commit `0dc61ed`, design log DL-089). Abdallah reviewed it at integration and changed how it is built (DL-090):
- leases became holds on their resource;
- every claim writes its item;
- leases are versioned;
- claims on response tasks were added.

He also connected it to the client, the load generator, the demo and the measurements. The spec asks for this in two places:
- p. 3: "resources and response tasks should be claimable through a time-limited lease or reservation";
- p. 3: "if the system cannot safely resolve a conflict automatically, it should detect the conflict and move the affected item into a clearly visible reconciliation state rather than silently accepting contradictory state".

## Operations (`crates/proto/src/domain.rs`)

| Operation | Who | What |
|---|---|---|
| `ClaimResource { resource, units, lease_ms, seen_version }` | anyone | `units` of a resource for `lease_ms` |
| `ClaimTask { incident, lease_ms, seen_version }` | anyone | the response task of an open incident, one responder at a time |
| `RenewLease { lease, extend_ms }` | the holder | extends the lease, never past its item's expiry |
| `ReleaseLease { lease }` | the holder | gives it up; in a pair, the other claimant gets the item |
| `ResolveReconciling { keep, drop }` | the item's owner | ends a pair: `keep` keeps the item, `drop` ends |
| `Query::Lease(id)`, `Query::Claims(item)` | anyone | a lease, or the live leases on an item, pairs shown |

`seen_version` is `None` for a claim made online. A claim made offline carries the version of the item the client last saw: the log position of the item's last write, from the client's cache. Such a claim is speculative, and is labelled so in the client's events and in the lease (`Lease::speculative`).

Results: `Claimed(lease)` (a claim, a renewal, or the lease kept by a resolution), `Reconciling(lease)`, `Released(other)` (a release; `other` is the lease that now holds the item if the release ended a pair), `Refused(reason)`.

## How a lease is kept (`crates/incident/src/claims.rs`)

- **A resource lease is a hold.** The lease's units are a `Hold` on the resource, with the lease's id, written in the same log entry as the lease.
  - `capacity == available + Σ holds.units` (Phase 1, DL-062) then covers leases too.
  - The planner never gives leased units to an incident.
  - A lease's units come back at its expiry, as an assignment's do.
- **Every claim writes its item.** A claim on a resource writes the resource; a claim on a task writes the incident, unchanged. The coordinator commits a plan only if every item it read is still at the version it saw (I3). So of two claims planned against the same state, the second is stale and is planned again, against the first.
- **Every lease has its own version.** Renewals, releases and resolutions read the leases they change, so two of them on one lease cannot both commit.
- **Time.**
  - A lease is timed and judged at the plan's time, kept within 5 s of the committed clients' clock (DL-072), like holds. A client with a fast clock gains at most those 5 s.
  - Queries about leases judge them at the same kind of time, so a query and a plan agree even when few requests are committed and that clock lags real time.
  - A lease never runs past its item's expiry.
  - Leases that ended are pruned with the rest of the state, at fixed log positions.

## Conflict policy (plan decision 8)

| Claims | Outcome |
|---|---|
| Both online | The first committed wins; the second is refused at once ("units not available", "the task is already claimed"). No conflict state. |
| One delayed | The same, by commit order: a claim planned before the other committed is stale and planned again. |
| One offline | Its speculative claim is sent on reconnection. If the item is still free, it is granted even if it changed: reconciled automatically. If a lease granted after the version it saw holds what it needs, both move into `Reconciling`. If the client had already seen that lease, it is refused like an online claim. |
| Both offline | The first to reach the cloud is granted (the item was free); the second makes the pair. |

**In `Reconciling`:**
- Both leases name each other (`reconciling_with`). Any client's query shows both claimants, and so does the catch-up read, so a client's cache sees pairs too.
- Units are not given twice: the resource holds what the larger of the two claims needs, not both.
- The later lease never outlives the earlier one, and a lease in a pair cannot be renewed, so a pair cannot outlast its first claim.

**Leaving `Reconciling`:**
- the item's owner resolves it;
- or either claimant releases, and the other gets the item;
- or the leases expire.

The load generator's owners keep the earlier claim: it acted on the state as it was, and the later one, made offline, did not.

**Refused instead of reconciled:**
- a speculative claim on a lease the client had seen: `Lease::granted_at`, the log position that granted it, is not after the version the claim carries, so it is a conflict the client knew of;
- a speculative claim on its own user's lease;
- a speculative claim on units held by incidents' assignments (emergency dispatch keeps them);
- a third claim on a pair (a pair has two claimants).

The client learns of the refusal on reconnection, as a `speculative_refused` conflict.

## Consistency model

- **Online claims are linearizable.** The log orders them, and the version check makes each granted claim hold units no other committed claim holds.
- **Speculative claims** are the one place the system accepts a decision made against stale state. It accepts it only as a visible `Reconciling` pair, bounded in time by the first claim's lease, or refuses it.
- **The cloud's version is the authority** for claims (plan decision 10). The version vectors on the client's copies (DL-087) are for updates that peers make while offline.

## Client, load generator, demo

- **Client** (`crates/client/src/middleware.rs`):
  - While the link is down, a claim is queued as speculative, against its item's version in the cache (0 if not cached). A claim already sent when the link went down is queued as sent, online.
  - On replay, a claim moved into `Reconciling`, or refused, is a `conflict` (`reconciling`, `speculative_refused`), counted in the episode's `reconciled` event (`claims_reconciling`, `claims_refused`).
  - Every answered claim, renewal, release and resolution is a `lease_claim` event: `op`, `item`, `outcome`, `speculative`, `version_changed` (known on replay), `lease`, `other`, `latency_us`, `phase`, `reason`.
- **Load generator** (`rm-loadgen`):
  - The mix gains `claim` (one unit of a resource; or, half the time when the user holds a live lease, its release) and `task`.
  - Claims aim at the same targets in every process: the `--claim-targets` resources with free units and unclaimed open incidents that come first in a shared order (a hash of the id, which spreads their owners over the processes), from the process's cache. Users claim what looks free to them; conflicts come from what changed since they looked. Fewer targets means more contention.
  - The offline claimant never releases a speculative lease, so it waits for the owner or the expiry. The online claimant does not know its lease was paired and releases it about half the time, which ends the pair by release.
  - Other flags:
    - `--claim-lease-secs`: the lease each claim asks for;
    - `--resolve-every-secs`: how often owners look in their cache for pairs on any item they own and resolve them (`lease_resolved` event);
    - `--offline-processes N`: only processes `0..N` of each client machine go offline.
- **Demo step 9, "Conflicting claim"** (`experiments/demo.sh`, `rm-loadgen conflict`), narrated as it runs:
  1. An owner offers a generator, and client A's cache sees it.
  2. A's link goes down, and A claims the generator: queued as a speculative claim.
  3. B, online, claims every free unit and is granted them. C, online, is refused.
  4. A comes back: the generator moves into `Reconciling`, and any client's query shows both claimants.
  5. The owner resolves for B, and the generator leaves `Reconciling`.

## Measurements

- Sweep `experiments/sweeps/conflict.toml`:
  - claim contention: 2, 8 and 32 targets, half the processes going offline;
  - share of offline claimants: 0, 25, 50 and 100% of the processes, 8 targets.
  - Both at 400 ops/s, a fifth of them claims, 10 s leases, 10 s offline episodes about every 20 s.
- Analysis `analysis/phase2_claims.py`, per run and per configuration:
  - conflicts by type: online race refused, speculative reconciled automatically, speculative moved into `Reconciling`, speculative refused;
  - claim latency;
  - time in `Reconciling`, by how the pair ended: by the owner (who looks every 2 s in a cache brought up to date every 2 s, so this is mostly those periods, up to about 4 s), by a claimant's release, or at expiry;
  - stale-version rejections of claims (the nodes' `replan` events): two claims planned against the same version, the later one planned again. This is the race; a refusal means the item was already held.
- Results (DL-090, DL-092; `results/summary/conflict/conflict.md`, figure `conflict.png`), 5 seeds, 35 runs, the final runs on the merged code:

| Configuration | Online refused: item held | Online planned again (stale) | Speculative into `Reconciling` | Speculative granted though changed | Claim latency p50 / p95 |
|---|---|---|---|---|---|
| 2 targets, half offline | 77% | 0.9% | 12% | 3% | 12.9 / 20.6 ms |
| 8 targets, half offline | 61% | 1.0% | 26% | 8% | 12.9 / 20.7 ms |
| 32 targets, half offline | 34% | 0.7% | 31% | 18% | 13.0 / 20.6 ms |
| 8 targets, none offline | 73% | 0.9% | - | - | 12.9 / 20.6 ms |
| 8 targets, all offline | 51% | 0.8% | 23% | 8% | 13.0 / 20.6 ms |

  - Pairs left `Reconciling` by the owner's decision in 65% of cases, at a median of 2.4–3.0 s (the owners' polling period and cache sync).
  - 32% ended at expiry, at a median of 2.8–6.8 s, and 3% by a release.
  - Claim latency is one commit, whatever the contention.

## Tests

- `crates/incident/tests/claims.rs`: 29 tests against a stand-in coordinator that rejects stale plans and plans them again. They cover:
  - every ordering of two claims, for resources and tasks;
  - each way out of `Reconciling`;
  - renewals and releases;
  - a release and a resolution planned together;
  - the planner and leased units;
  - pruning;
  - the lagging and the fast clock;
  - a late task renewal after another user's claim;
  - what a speculative claim may contest: a lease it had seen, its own, one that lost its hold;
  - leases in the catch-up read;
  - 60 random interleavings of 120 operations planned against old snapshots, checked after every commit for units given twice. Removing the version check from a claim fails three tests, the interleavings included.
- `crates/incident/src/claims.rs` unit tests.
- `crates/node/tests/phase2_localhost.rs`, `a_conflicting_claim_made_offline_ends_in_reconciling_and_its_owner_resolves_it`: the demo scenario against three real nodes.
- `crates/loadgen/src/workload.rs` (claim draws) and `analysis/test_phase2_claims.py`.

## Not done

- **Three-way `Reconciling`.** A third claimant on a pair is refused.
- **Task claims once resources are dispatched.** The planning snapshot holds only open incidents (DL-058). A task lease granted before then stays valid: it is the responsibility for the response, not the resource units the planner dispatches.
- **Released leases in the catch-up.** The catch-up lists a lease as last written; a released or resolved lease is not listed again, so a cached copy may outlive it until its expiry.
- **Peer updates carrying `Reconciling`:** they come with workstream B's peer layer. Clients see it through queries meanwhile.
