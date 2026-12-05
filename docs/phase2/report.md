# RescueMesh — Phase 2 report: discovery, P2P operation and offline reconciliation

> **The submitted Phase 2 report is `docs/phase2/104_phase2_report.pdf`** (source `104_phase2_report.md`, Word `104_phase2_report.docx`). This file is the integration draft it grew from, kept for the record.

CSCE 4411 term project, Phase 2 (due 5 December 2026). This report covers what Phase 2 added to the Phase 1 cloud: the replicated discovery and presence service, direct peer-to-peer communication with bounded dissemination, offline operation and reconciliation, and leases with conflict handling. It covers how these were integrated into one system and how they were measured. The Phase 1 report still describes the election, load balancing and fault tolerance; this report refers to it where Phase 2 builds on them.

**Sources.** Every decision is in `docs/design-log.md` (DL-078 to DL-092). The workstream documents give details:
- `docs/workstream-b-phase2.md`: peers;
- `docs/workstream-d-phase2.md`: claims;
- `docs/workstream-e-phase2.md`: offline;
- `docs/phase2/report-*.md`: the drafts this report assembles;
- `docs/protocol-v2.md` §14: the wire protocol.

Every number below comes from a committed summary under `results/summary/`, produced by a script in `analysis/` from a sweep in `experiments/sweeps/`.

## 1. Architecture and process/node model

```
client machine (x3)                                   cloud node (x3), one process each
  rm-loadgen frontend                                   core thread: NodeTask
    K worker processes, each:                             replication core (log, election, view)
      M simulated users (tasks)                           selection (MWBE)
        incidents, offers, claims ---- multicast ---->    state = PresenceState {
        presence (register/refresh/move/leave) ---->          incident::State  (+ leases, change index)
        discovery queries, catch-up reads -------->           directory::Directory }
      one offline switch + outbox + cache                 planning pool: WithPresence(IncidentPlanner)
      one peer listener (PeerNode) <---- P2P ---->        operator channel (rm-ctl)
          other client processes' peer listeners
```

- **One integrated system.** Everything that changes shared state is a committed write on the Phase 1 path:
  - incidents, resources and assignments (Phase 1);
  - presence records (C, DL-078);
  - leases (D, DL-090).

  A client multicasts each request to the three nodes, MWBE elects the executor, the executor plans it, the coordinator orders it in the log, and every node applies it in log order. Duplicates are suppressed by request id (I1), and concurrent plans are serialised by the version check (I3).
- **What is not committed** goes directly between client processes: incident summaries, resource offers, assignment updates and acknowledgments, disseminated to a zone's followers (B, DL-088, DL-091). The cloud only tells peers where each other is (discovery).
- **The client process** is the unit of everything client-side. One peer listener per process is the endpoint of all its users (plan decision 5), and one offline switch per process takes all its traffic down (decision 11). Its outbox and its cache of the cloud's state serve all its users (E, DL-087).
- **Phase 1 is unchanged** underneath: the election, failure detection, views, rejoin and fault injection. A node that rejoins rebuilds the directory and the leases from the log like everything else.

## 2. Protocols and message formats

Cloud channels (`docs/protocol-v2.md`; `PROTOCOL_VERSION` 5):

| Addition | Messages | Timeouts, retries, duplicates |
|---|---|---|
| Presence (C) | `Op::Presence`: register, refresh, move, deregister; `Query::Presence`: who is online / in a zone / with a capability / one user / digest | Phase 1 client retries with backoff; request id suppresses duplicates; refresh every 10 s on a 30 s lease; a user re-registers after a whole lease without a committed refresh |
| Catch-up (A) | `Query::ChangesSince { zones, after, limit }` → `Changes { incidents, resources, assignments, leases, upto, complete }` | Paged; `upto` never goes backwards, so answers from different nodes miss and repeat nothing |
| Claims (D) | `ClaimResource`, `ClaimTask`, `RenewLease`, `ReleaseLease`, `ResolveReconciling`; `Query::Lease`, `Query::Claims` | Phase 1 retries; a stale plan is planned again by the executor |
| Operator (A) | `rm-ctl directory`, `rm-ctl find` | Answered whatever the node's status |

Peer channels (`proto::peer`, `PEER_PROTOCOL_VERSION` 1):
- **Messages:** `Hello`, `Subscribe`, `Update` (`UpdateId`, zone, hop, hop limit, send time, expiry, version, speculative label, payload), `Pending`, `Ack`.
- **Framing:** the same 4-byte length and postcard body as the cloud.
- **Reliability:** each direction is a numbered stream with cumulative acknowledgment. Retransmission starts at 200 ms and doubles to 1.6 s, and the receiver drops duplicate numbers. A peer is Down after 3 s without acknowledgment progress or after 5 resends. It is probed with backoff from 0.5 to 5 s, and a fresh hello makes a stalled sender resend at once.
- **Duplicates across paths:** a 60 s seen set of update ids.

## 3. Discovery and presence (workstream C, integrated by A)

**The directory** (`crates/directory`) holds, for every online user, its role, zone, peer endpoint and capabilities (spec p. 4).
- **Replication.** Presence operations are committed writes that carry the operation; every node applies the same rules in log order, so the three directories are identical after the same entries (DL-078).
- **Time** comes from the log, not from a node. A write is applied at the client's timestamp, capped by the median of the recent writers. Pruning happens at fixed log positions, so a minority of wrong clocks cannot hide, prune or shorten anyone else's record (DL-079, DL-085).
- **One record per user.** Repeats are suppressed by request id, late requests of a run are ignored, and a restarted client replaces its record by timestamp (DL-080, DL-085).
- **Queries** use indexes by zone, by capability, and by both (DL-081). Their answers say which log position they reflect.

**Peer discovery flow:**
1. A user registers, and a background task refreshes every 10 s.
2. The peer layer asks `Presence::discover(InZone(z))` before sending to a zone, at most every 2 s per zone.
3. The answer lists each user's endpoint, its process's peer listener.
4. The peer layer connects directly; the cloud is not on that path.

**Agreement.** Each node can report a hash of its whole directory, and records the hash at every 1,024 log positions. `rm-ctl directory` compares the three nodes at a shared position, which shows they agree even under churn (DL-083).

## 4. P2P protocol and bounded dissemination (workstream B)

- **Endpoints and links:** Section 2.
- **Subscriptions.** A user follows a zone if its process said so, or if the latest discovery answer lists it there.
- **Dissemination** (decision 6):
  - **Gossip** (default, `f = 3`, `h = 3`). The origin sends to at most `f` follower processes. A process forwards an update once, on first receipt, to at most `f` more while `hop < h`, never back to the sender's or the origin's process. That bounds an update to `f + f² + … + f^h` sends.
  - **Direct fan-out** (the baseline, one config line). The origin sends to every follower process and nobody forwards.
  - **Fan-out counts processes.** A receiving process delivers to all its users that follow the zone. Duplicates come from gossip, and from resends after a link failure.
- **Duplicate suppression:** the seen set (60 s), a staleness check on the origin's send time, and an obsolescence check on the item's version.
- **Pending updates** (spec p. 4). A sender holds updates for an unreachable process, once per process:
  - at most `R = 32` per addressee, never past the update's expiry or 120 s, and at most 4,096 addressees;
  - a newer version of an item replaces an older one;
  - held updates are delivered in order on the process's hello;
  - each drop is counted with its reason (obsolete, expired, retention, destinations).
- **Offline.** The peer layer obeys the offline switch, and resumes only once the cloud side has caught up (decision 9's order, DL-091).

## 5. Offline operation and reconciliation (workstream E)

The best-effort policy (spec p. 3–4; plan decision 9; `docs/workstream-e-phase2.md`):
- **Allowed offline:**
  - reporting incidents, which get new ids so cannot conflict;
  - offering and updating one's own resources, where the owner is authoritative;
  - reading the cache;
  - claiming others' resources or tasks speculatively, labelled as such (Section 6).
- **Not allowed offline:** presence operations, so the user lapses from the directory.
- **While offline:**
  - every write joins an outbox under its own request id, also logged to a local file;
  - reads are answered from the cache of the process's zones, if it can;
  - nothing is sent or received, toward the cloud or the peers.
- **Reconnecting**, in order:
  1. Fetch what changed in the process's zones since the cache's log position (`ChangesSince`).
  2. Detect queued updates whose target the cloud changed meanwhile (`concurrent_update`).
  3. Replay the outbox in order under the original request ids, which is idempotent (I1); an entry whose TTL ran out is dropped as obsolete.
  4. Catch up again.
  5. Go online, at which point peers deliver what they held.
- **Versions.** Copies that peers change offline carry version vectors; the cloud's log position stays the authority for committed state (decision 10).

## 6. Leases, conflicts and `Reconciling` (workstream D)

- **What can be claimed.** A client claims units of a resource, or the response task of an open incident, for a time-limited lease (spec p. 3).
- **A resource lease is a hold on the resource.** So `capacity == available + Σ holds` covers it, and the planner never gives leased units to an incident.
- **Every claim writes its item, and every lease has its own version.** The coordinator's version check therefore decides which of two concurrent claims commits (DL-090).

**Conflict policy** (decision 8):

| Claims | Outcome |
|---|---|
| Both online | The first committed wins; the second is refused at once. |
| One delayed | The same, by commit order: a plan made before the other committed is stale and planned again. |
| One offline, the item still free | Granted on reconnection, even if the item changed: reconciled automatically. |
| One offline, the item held by a lease it could not have seen | Both leases move into `Reconciling`, each naming the other, and both claimants are visible to every client. |
| One offline, the item held by what it had seen, its own lease, or assignments | Refused on reconnection. |

- **"Could not have seen"** means the lease was granted after the version the offline claim carries (`Lease::granted_at`).
- **Leaving `Reconciling`.** A pair ends by the owner's decision, by either claimant's release (the other gets the item), or at expiry; the later lease never outlives the earlier one.
- **No double grant.** The resource holds what the larger of the two claims needs, not both, so a unit is never given twice.

## 7. Consistency model

| State | Model |
|---|---|
| Incidents, resources, assignments, leases | One replicated state machine. Updates are totally ordered by the log and serialised by version checks (linearizable for online operations). Reads come from one node's applied state and may trail by one replication round (DL-019); never from a node that is catching up (DL-077). |
| Presence | Totally ordered by the log; applied by deterministic rules at times derived from the log. Every node holds the same directory after the same entries. Queries are as above. |
| Catch-up | Exact up to the stated `upto`. |
| Peer copies | Best effort: delivered at most once per process; bounded by `h` and the seen set; may be lost to a peer unreachable beyond the retention limits (counted). A copy can carry the cloud's `seq` and a version vector (decision 10). `rm-loadgen` publishes copies of committed results without them, because a client is not told the log position of its commit. The cloud stays the authority. |
| Offline changes | Writes are replayed under their original ids (idempotent). Updates that crossed a cloud change are detected and reported. The owner's change wins for its own resource. Speculative claims are accepted only as a visible `Reconciling` pair, or refused. |

## 8. Test plan and required use cases

| Scenario (spec p. 6) | Automated test | Live demo (`experiments/demo.sh`) |
|---|---|---|
| Normal operation, load imbalance, server failure, server recovery | Phase 1 suites (`replication`, `node`) | steps 1–5 |
| Peer discovery | `node/tests/phase2_localhost.rs` (200 users, digests equal on three real nodes; a node silenced under churn agrees after rejoining); `directory/tests` | step 6: `rm-ctl find`, `rm-ctl directory` |
| Direct P2P exchange | `peer/tests/{transport,dissemination,pending,cloud}.rs` (the cloud test checks the nodes' bytes) | step 7: `rm-loadgen p2p-demo` |
| Offline peer | `client/tests/offline.rs`; `phase2_localhost.rs` (offline client with a real conflict); `peer/tests/pending.rs` | step 8: a process offline for 15 s, narrated |
| Conflicting claim | `incident/tests/claims.rs` (29 tests, including 60 random interleavings against a stand-in coordinator); `phase2_localhost.rs` | step 9: `rm-loadgen conflict` |
| Scale/stress | sweeps below | — |

The whole demo, steps 1–9, ran against the emulated lab on the final code (`experiments/demo.sh --machines experiments/machines.docker.toml --config config/docker.toml`); its transcript is `results/summary/demo/phase2-demo-lab.log` (DL-092).

Totals: 340 Rust tests and 89 Python tests (analysis and sweep planning), with `cargo test --workspace` and `pytest analysis experiments`; clippy runs with `-D warnings`. One Phase 1 test, `no_false_suspicion_while_planning_saturates_every_core`, oversubscribes the CPU threefold on purpose and fails when another CPU-heavy job shares the machine; it passes on an idle machine.

## 9. Experimental methodology

- **Platform.** The emulated lab (DL-077): three cloud containers with 3 CPUs each and three client containers with 3 CPUs each on one private network, with the lab's measured round trip added to every packet (3.3 ms average).
- **Runs.** `experiments/run_sweep.py` runs every configuration with 5 seeds. Each run has a warm-up, a measured window, a drain and a settle period; clients share one start time.
- **Final runs.** Every Phase 2 sweep below was run again on the merged code (commit `019682d`, the tree of `main` at `8528bc6`) on 5 December 2026, on an otherwise idle host: 150 runs, none failed or was rerun (DL-092). Every Phase 2 number in Section 10 comes from these runs, except the loopback results in Section 10.2 (`rm-peer-bench`, DL-088).
- **Raw data.** Every node and client process writes a JSON-lines event log (`proto::event`), and each client process also writes a summary. Raw runs are kept in `results/raw/` (not committed).
- **Analysis.** Scripts in `analysis/` give per-run measures and per-configuration means with Student-t 95% intervals:
  - `analyze.py` (Phase 1 measures);
  - `presence.py`;
  - `phase2_offline.py`;
  - `phase2_claims.py`;
  - `phase2_p2p.py`.

  Each has tests on synthetic logs.

Sweeps:

| Sweep | Varies | Runs |
|---|---|---|
| `presence.toml` | 0–6,000 users at 400 ops/s; the coordinator silenced | 25 |
| `offline.toml` | offline 5/10/20 s at 400 ops/s; 200/400/800 ops/s at 10 s | 30 |
| `conflict.toml` | 2/8/32 claim targets; 0–100% of processes offline | 35 |
| `p2p.toml` | direct against gossip (`f`, `h`), 12 and 24 processes, offline peers, a baseline without peers | 45 |
| `integrated.toml` | 200/500/1,000 ops/s with every Phase 2 workload at once; the coordinator silenced 10 s | 15 |

Peer dissemination was also measured on loopback with up to 64 processes (`rm-peer-bench`, `results/summary/p2p/`, DL-088).

## 10. Results

### 10.1 Discovery and presence (DL-086; `results/summary/presence/`, `results/summary/presence-phase1/`)

- **Cost.** With 0 to 6,000 users refreshing every 10 s on top of 400 incident ops/s (up to 648 presence writes/s, 1,027 log entries/s), incident latency did not rise. The median stayed at 12.3–13.3 ms, and p99 went from 31.4 to 25.6 ms. Presence writes take 11 ms at the median and 22–23 ms at p99. Batching refreshes was not needed (decision 1).
- **Convergence.** The last node applies a committed presence entry about 3 ms after the first at the median, and 7–10 ms at p99. Over 474,000 entries, all three nodes applied every one with the same outcome.
- **Discovery queries:** 3.1 ms at the median, 3.9–4.0 ms at p99.
- **Failure.** With the coordinator silenced for 10 s during churn (3,000 users):
  - about 3,200 presence writes committed during each silence (16,128 over the five runs);
  - failover took 0.7 s (± 0.3 over the seeds), close to Phase 1's 0.5–0.67 s;
  - the woken node caught up about 7,100 entries in 0.25 s and then agreed on every entry;
  - no node was falsely suspected or wrongly removed in 25 runs.
- **Limit.** The log is in memory, and node memory grows 48–69 MB a minute at these rates, so one run of the cluster is bounded to tens of minutes.

### 10.2 P2P dissemination (DL-088, DL-091, DL-092)

**Loopback** (`results/summary/p2p/`, one machine, up to 64 processes, 3 seeds):
- No process delivered an update twice, and no update travelled beyond `h`.
- Direct fan-out reached every follower, at a cost of one copy per follower.
- Gossip bounds the origin's cost at `f`, at the price of duplicates and, in large zones, completeness. For example, in 64-process zones gossip with `f = 3, h = 3` reached 45% of followers at 0.22 duplicates per copy. In 8-process zones it reached 99.3%.

**Emulated lab** (`results/summary/p2p-lab/`). Three client machines, 12 or 24 processes with 40 users each, 30 zones (so a zone is followed by about three quarters of the processes), the Phase 1 workload at 200 ops/s. Every committed report and offer is published to its zone's followers, and one summary in ten is acknowledged. Means over 5 seeds:

| Configuration | Delivered | Updates complete | Latency p50 / p99 | Copies per delivery | Peer traffic | Nodes received |
|---|---|---|---|---|---|---|
| Direct, 12 processes | 100% | 100% | 2 / 3 ms | 1.0 | 235 KB/s | 185 KB/s |
| Gossip `f = 2, h = 2`, 12 | 60% | 2% | 2 / 5 ms | 1.2 | 153 KB/s | 185 KB/s |
| Gossip `f = 3, h = 3`, 12 | 96% | 74% | 2 / 5 ms | 2.4 | 523 KB/s | 185 KB/s |
| Direct, 24 processes | 100% | 100% | 2 / 3 ms | 1.0 | 672 KB/s | 219 KB/s |
| Gossip `f = 3, h = 3`, 24 | 83% | 7% | 2 / 6 ms | 1.8 | 926 KB/s | 219 KB/s |
| Gossip `f = 4, h = 3`, 24 | 94% | 38% | 2 / 5 ms | 2.5 | 1.47 MB/s | 219 KB/s |
| No peer layer, 12 | – | – | – | – | 0 | 174 KB/s |

"Delivered" is the share of (update, following process) pairs that received the update; "complete" is the share of updates that reached every following process.

- **Correct in every configuration.** Of about 609,000 updates, no process delivered one twice, and none travelled beyond `h`.
- **At these zone sizes, direct fan-out is complete, and cheaper than every gossip setting that comes close to it.** A zone here is followed by 9 of 12 processes, or 18 of 24. Gossip forwards mostly to processes that already have the update: with `f = 3, h = 3`, 59% of the copies it sends are duplicates with 12 processes and 45% with 24, and it still misses 4% and 17% of followers. Only `f = 2, h = 2` sends fewer bytes than direct fan-out, and it reaches 60% of followers. Gossip bounds what the origin sends at `f`. That matters only when a zone holds many more processes than here; the loopback sweep shows the same trade-off. `f = 2, h = 2` is too small for these zones.
- **Offline peers.** With one process in four going offline for 10 s about every 20 s:
  - direct fan-out delivered all 64,499 updates held for them, a median of 6.1 s after they were published;
  - gossip `f = 3, h = 3` delivered 91,537 of 91,993. The other 456 were dropped at the retention limit `R = 32`, the oldest first, and counted.
- **The cloud does not carry peer payloads.** The nodes received 174 KB/s without the peer layer and 185 KB/s with it, while 153 KB/s to 1.5 MB/s went between the peers. The small rise is the discovery reads, which also lower the nodes' bytes per client request from 240 to 190.

### 10.3 Offline operation (DL-087; `results/summary/offline/`)

| Configuration | Episodes | Reconciliation delay p50 / p95 | Replayed / episode |
|---|---|---|---|
| 5 s offline, 400 ops/s | 129 | 3.1 / 3.7 s | 235 |
| 10 s offline, 400 ops/s | 100 | 6.2 / 7.1 s | 458 |
| 20 s offline, 400 ops/s | 70 | 9.1 / 13.5 s | 712 |
| 10 s offline, 200 ops/s | 107 | 2.6 / 3.1 s | 185 |
| 10 s offline, 400 ops/s (rate series) | 100 | 6.2 / 7.1 s | 458 |
| 10 s offline, 800 ops/s | 61 | 19.0 / 32.1 s | 1,526 |

- **Every episode reconciled.** All 567 did, with 0 writes stranded.
- **Reads offline:** 97–98% were answered from the cache.
- **Conflicts:**
  - 3,668 `concurrent_update`, over a window with known false positives;
  - 323 `refused_on_replay`, all of them the planner's re-plan cap under contention ("resources kept changing; please retry"; 532 counting warm-up and drain).
- **The delay is set by the serial replay,** about one commit per write. Replaying users in parallel would remove most of it (not built).

### 10.4 Claims and conflicts (DL-090; `results/summary/conflict/`)

| Configuration | Online refused: item held | Online planned again (stale) | Speculative into `Reconciling` | Speculative granted though changed | Claim latency p50 / p95 |
|---|---|---|---|---|---|
| 2 targets, half offline | 76% | 0.9% | 12% | 3% | 12.9 / 20.6 ms |
| 8 targets, half offline | 61% | 1.0% | 26% | 8% | 12.9 / 20.7 ms |
| 32 targets, half offline | 34% | 0.7% | 30% | 18% | 13.0 / 20.6 ms |
| 8 targets, none offline | 73% | 0.9% | - | - | 12.9 / 20.6 ms |
| 8 targets, all offline | 51% | 0.8% | 23% | 8% | 13.0 / 20.6 ms |

- **A claim costs one commit,** whatever the contention.
- **The race is rare.** Two claims planned on one version are about 1% of online claims.
- **Most refusals are of items already held** by an earlier lease or by dispatch.
- **How the 7,463 pairs left `Reconciling`:**
  - 65% by the owner's decision, at a median of 2.4–3.0 s (the owners' polling period plus the cache sync);
  - 32% at expiry;
  - 3% by a release.

### 10.5 The integrated system (DL-092; `results/summary/integrated*/`)

Every client process (4 per client machine, 50 users each) ran everything at once:
- the Phase 1 operations with claims on resources and tasks;
- presence: registration, refreshes, moves and discovery;
- the peer layer (gossip `f = 3, h = 3`);
- offline episodes: one process in four goes offline for 10 s about every 30 s.

The coordinator was silenced for 10 s, 15 s into the measured window. 5 seeds per load:

| Offered (ops/s) | Completed (ops/s) | Latency p50 / p95 / p99 | p99 during the silence | Failover | Catch-up |
|---|---|---|---|---|---|
| 200 | 335 | 8.8 / 20.1 / 27.5 ms | 207 ms | 0.6 s | 2,550 entries in 0.28 s |
| 500 | 632 | 10.2 / 20.5 / 31.6 ms | 240 ms | 0.7 s | 5,400 entries in 0.24 s |
| 1,000 | 1,010 | 11.4 / 23.0 / 43.5 ms | 319 ms | 0.7 s | 10,300 entries in 0.30 s |

"Completed" counts every request answered in the measured window, including presence registrations, refreshes and moves and the discovery reads, which come on top of the offered rate; latency is over the same requests. It leaves out the claim owners' decisions, which are logged as background work, and the writes a reconnecting process replays, which are logged as reconciliation. At 1,000 ops/s replays take about 25 s (below), so completed is close to the offered rate there.

- **Phase 1's behaviour holds with every Phase 2 workload running.** Failover took 0.6–0.7 s, and no node was falsely suspected or wrongly removed in 15 runs. After the silence, p99 returned to its level before it (24.7 and 25.1 ms at 200 ops/s; 35.1 and 36.1 ms at 1,000).
- **The directory agrees.** Of about 65,000 presence entries, 8,700 of them committed during the silences, every one was applied by all three nodes with the same outcome. Discovery took 3.1 ms at the median.
- **Claims** took 12.0–12.8 ms at the median and 19.4–20.7 ms at p95; 1.2–1.5% of online claims were planned again on a stale version. Of 2,497 `Reconciling` pairs, 70% were resolved by the owner, 22% at expiry and 8% by a release.
- **Offline.** All 36 episodes reconciled, with 0 writes stranded. The delay was 2.3 s at the median at 200 ops/s and 7.4 s at 500. At 1,000 ops/s it was 25 s, over only 6 episodes: the serial replay of over 2,000 writes (Section 10.3).
- **Reads offline.** 29%, 54% and 71% were answered from the cache at the three loads. The misses are essentially discovery queries: the cache holds the zones' incidents, resources and leases, not the directory, and only the cloud can answer who is where. The answered shares are consistent with the workload's share of reads that are not discovery queries (33%, 56% and 71%). The event log does not name the query, so this is inferred from the rates; the offline sweep, without presence, answered 97–98%.
- **Peers.** Gossip delivered 95% and 94% at 200 and 500 ops/s, and 81% at 1,000; no process delivered an update twice. The fall at 1,000 is the retention limit. `R = 32` bounds what one peer holds for one addressee. At 1,000 ops/s a peer has far more than 32 updates for a process within its 10 s absence, so 79% of those held were dropped, the oldest first, and counted (all but 0.4%, which expired, at the limit); at 200 ops/s 0.2% were. A process that returns gets its state from the cloud's catch-up, so these drops lose peer copies, not committed state.
- **Memory** grows 50–113 MB a minute at these loads, so the bound of Section 10.1 (a run of tens of minutes) still holds.

### 10.6 Limits of the measurements

- **The emulated lab is not the real lab.** It has one host, CPU quotas and an emulated round trip; a confirmation run on the six machines remains to be done.
- **Phase 2 was measured at one or a few incident rates per sweep.** The Phase 1 sweeps cover the rest.
- **The claim workload's owners poll every 2 s,** so the time to the owner's decision measures that period, not the cloud.
- **P2P latency** is the receiver's wall clock minus the origin's, measured from the publish, which comes after the commit and the discovery read. In the emulated lab all machines share one host clock. On the real machines it depends on NTP, whose offset is logged.
- **Peer and node bytes.** Runs with the peer layer also make discovery reads, which count as client requests at the nodes. So the nodes' bytes per client request against the baseline show the direction, not an exact zero. The direct evidence that peer payloads never reach the nodes is in the tests: no node logs a peer event, and the nodes' counters are checked against three real nodes.
- **Zone sizes.** In the lab sweep a zone is followed by most of the processes, which favours direct fan-out. Gossip's advantage needs zones of many more processes than six client containers can run; the loopback sweep covers up to 64.
- **"Direct P2P".** Each client process runs one peer listener for its simulated users (plan decision 5), so two users of one process exchange updates in memory. Whether a listener per process counts as direct P2P is one of the questions for the instructor (plan, Section 1.4).

## 11. Design decisions changed during Phase 2

| Decision | Planned | What we did, and why | Entries |
|---|---|---|---|
| 1 Directory writes | Through the log, batching as fallback | Through the log; batching not needed (no measurable cost) | DL-078, DL-086 |
| 2 Presence expiry | Clamped committed clock | Medians of the recent writers, after review found two fast clocks could prune everyone | DL-079, DL-085 |
| 3 Duplicate registrations | Newer incarnation replaces | The client's timestamp decides (incarnations are random) | DL-080, DL-085 |
| 4 Presence outside the snapshot | As planned | — | DL-078 |
| 6 Dissemination | Gossip with direct baseline | As planned; pending held once per process, not per user (review). In the lab's zones, followed by most processes, direct fan-out was complete and cheaper than gossip settings of similar reach; gossip pays only in larger zones | DL-088, DL-091, DL-092 |
| 8 Claims | Built on holds | Built on holds after the first design over-committed. Every claim writes its item, and speculative claims contest only leases they could not have seen. | DL-089, DL-090 |
| 9 Offline order | Replay, catch up, peers | Catch up, detect conflicts, replay, catch up, then peers | DL-087, DL-091 |
| 11 Offline switch | Per user or process | Per process | DL-087 |
| A: `rm-ctl directory` | Compare live digests | Checkpoints at fixed log positions (live digests never match under churn) | DL-083 |
| Wire format | — | `PROTOCOL_VERSION` 4 (presence, catch-up), then 5 (claims) | DL-082, DL-090 |

## 12. Libraries and our own work

No new library in Phase 2 (Phase 1 list: `tokio`, `serde`, `postcard`, `toml`, `clap`, `sysinfo`; `numpy`, `scipy`, `matplotlib` for analysis). Designed and written by the team:
- the replicated directory and its time rules;
- the catch-up index;
- digest checkpoints;
- the peer transport, dissemination and pending store;
- the offline switch, outbox, cache and reconciliation;
- leases on holds with the conflict policy and `Reconciling`;
- the workloads, sweeps, analyses and demo steps 6–9.

## 13. Contributions

Each member is expected to explain the whole architecture at the demo (plan, "Shared by everyone"). Each member should check and complete their own paragraph.

- **Abdallah Afifi (A: cloud side and integration):**
  - the Phase 2 plan and interfaces;
  - the catch-up read and change index (DL-082);
  - digest checkpoints, `rm-ctl directory` and `rm-ctl find` (DL-083);
  - the presence workload, sweep and analysis (DL-084, DL-086);
  - integration and review of every workstream, with fixes: the directory's clock rules (DL-085);
  - the completion of offline operation end to end (DL-087);
  - the integration of claims as holds, with speculative claims (DL-090);
  - the peer layer's crate root, review fixes and `rm-loadgen` integration (DL-091);
  - the offline, conflict, P2P and integrated sweeps and analyses, and the final runs of every Phase 2 sweep (DL-092);
  - demo steps 6–9;
  - this report.
- **Hanna Shehab (B: peer transport and dissemination):**
  - `crates/peer`: peer listener, acknowledged streams, failure detection, subscriptions, gossip and direct fan-out, seen set, pending store, versions;
  - the peer messages and `[p2p]` configuration;
  - `rm-peer-bench` and the loopback sweep (DL-088).
- **Joudy (C: discovery and presence):**
  - the presence types in `proto`;
  - `crates/directory`: records, deterministic apply rules, indexes, queries, digest, the client agent;
  - their tests;
  - DL-078 to DL-081 and the directory report draft.
- **Youssef Badawy (D: leases and conflicts):**
  - the claim, renew, release and resolve operations, the lease type and the conflict policy for online and speculative claims;
  - tests for every ordering of two claims (DL-089).
- **Sara Faheem (E: offline operation):**
  - the first version of the offline mode: the outbox file, version vectors, the offline switch in the middleware and the reconnect routine;
  - the offline workload design (`docs/workstream-e-phase2.md`).
