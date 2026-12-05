# Report draft: the cloud side of Phase 2 (workstream A)

Draft of the Phase 2 report sections workstream A owns (Phase 2 plan, Section 2 A): the system architecture update, the consistency model for discovery and catch-up, how we verify the replicas agree, the measurements of what presence costs the cloud, the test plan additions, the library/own-work split, and the design decisions that changed. The sections on leases and conflicts (D), the peer protocol (B) and offline operation (E) are written by their owners; this draft marks where they go.

Code: `crates/proto` (presence types by C, catch-up types by A), `crates/directory` (C, with review fixes), `crates/incident/src/state.rs` (catch-up index), `crates/node` (wiring, operator commands), `crates/ctl`, `crates/loadgen/src/presence.rs`, `analysis/presence.py`, `experiments/sweeps/presence.toml`. Decisions: DL-078 to DL-086.

## 1. Architecture and process/node model, Phase 2

The Phase 1 picture holds, with three additions.

```
client machine (x3)                                  cloud node (x3), one process each
  rm-loadgen frontend                                  core thread: NodeTask
    K worker processes                                   replication core (log, election, view)
      M simulated users (tasks)                          selection (MWBE)
        Phase 1 operations ----multicast to all 3--->    state = PresenceState {
        presence (register/refresh/move/leave) --->           incident::State  (+ change index, DL-082)
        discovery queries ------------------------>           directory::Directory (C) }
        catch-up reads (ChangesSince) ------------>       planning pool: WithPresence(IncidentPlanner)
      one peer listener per process (B) <--- P2P --->  operator channel: status, silence, load,
                                                          directory, find (rm-ctl)
```

- **The directory is part of the node's replicated state.** A presence operation is an ordinary write on the Phase 1 path: multicast by the client, an executor elected by MWBE, planned (a cheap check that wraps it as a write), committed by the coordinator, applied by every node in log order (DL-078). The directory sits beside the incident state, outside the planning snapshot, so thousands of presence records never add to the copy a commit may make (plan decision 4).
- **A catch-up read** lets a client that was away fetch only what changed in its zones since the last log position it saw (DL-082). It is the cloud's half of offline reconciliation; the client's half (outbox, replay, merge) is E's.
- **Peer endpoints.** Each client process will run one peer listener for all its users (plan decision 5, workstream B). Until it exists, a user publishes `client<machine>.<process>:0`, which names that process.
- Every Phase 1 mechanism carries over unchanged: transparency (clients multicast and never name a node), failover, rejoin and fault injection. The directory is recovered by a rejoining node from the log like everything else.

## 2. What goes through the cloud in Phase 2

| State or message | Path | Consistency |
|---|---|---|
| Incidents, resources, assignments | Committed writes (Phase 1) | Total order, version-checked plans (I3) |
| Presence: register, refresh, move, deregister | Committed writes, applied by rules in log order (DL-078) | Same directory on every node after the same entries |
| Leases and reservations (D) | Committed writes with the version check (protocol Section 11) | Written by D |
| Discovery queries, incident queries, catch-up reads | Answered by one node from applied state | May trail the coordinator by one replication round (DL-019); never from a node that is catching up (DL-077) |
| Peer payload: incident summaries, acknowledgments, offers (B) | Directly between client processes | Not through the cloud |

## 3. Consistency model: discovery, presence and catch-up

**Presence writes are totally ordered by the log.** Each is one committed entry. Every node applies the same entries in `seq` order with the same deterministic rules (C's `directory::table`), so after the same prefix every node holds the same directory. Duplicates of one request are suppressed by `reqID` (I1). Within one run of a client, later requests win (the request sequence orders them). Between runs of a client, the client's own timestamp decides (DL-080, DL-085).

**Time comes from the log, not from any node.** A write is applied at the client's timestamp, capped at 5 s past the later of the user's own expiry and the median time of the other recent writers. Pruning uses the median of the same sample: each user still writing, at the latest time it claimed, counted at most once per refresh interval however often it writes, and dropped once it has missed about two rounds (DL-085). Expiry is judged at the query's own time. A minority of wrong clocks, even every user on one of the three client machines, cannot move a median, so it cannot hide, prune or shorten anyone else's record. A fast client can only keep its own record alive up to its clock lead.

**Reads.** A discovery query is answered by the first node to reply, from its applied state, at the query's timestamp. It can miss a write committed in the last replication round, which the end-to-end test observed directly: right after 200 registrations were acknowledged, a query to one zone returned 8 of 20 users from a node that had not yet applied the rest. Measured staleness is in Section 5. The client caches answers for 1 s, and the cache never answers a query larger than the one it stored (DL-085).

**Catch-up reads are exact up to a stated position.** A `ChangesSince` answer holds every item in the asked zones written after `after` and up to `upto`, each once and as last written, and nothing written after `upto`. The client continues from `upto`, so a sequence of answers misses nothing and repeats nothing, even when the answers come from different nodes: `upto` never goes backwards. The one exception is an item pruned in between. It expired at least 60 s before the prune, so the client's own copy already reads as expired.

**Under failure.** With one node silent, presence writes and reads continue on the other two (the failure run in Section 5). A node that rejoins applies the presence entries it missed with the same rules and reaches the same directory, which the digests confirm.

**Leases and offline changes:** sections by D (claims, `Reconciling`) and E (outbox, speculative actions, version vectors).

## 4. Checking that the three directories agree

Each node can report a 64-bit FNV-1a hash of its whole directory: every record, every ordering mark and the pruning clock, in `ClientId` order (C, DL-081). Under churn the three nodes are almost never at the same applied position when asked, so every node also records the hash at each multiple of 1,024 log positions and keeps the last 16 (DL-083). `rm-ctl directory` compares the nodes at a shared current position if they reach one within five polls, otherwise at the latest checkpoint all three recorded. `rm-ctl find --zone Z --capability K` asks every node the same discovery question for the demo.

## 5. Results

Filled in from `results/summary/presence/` (sweep `experiments/sweeps/presence.toml`, analysis `analysis/presence.py`).

Sweep `experiments/sweeps/presence.toml` in the emulated lab, 5 seeds, the final runs on the merged code (DL-092); analysis `analysis/presence.py` (summary `results/summary/presence/presence.md`, figure `presence-latency.png`) and `analysis/analyze.py` for failover (`results/summary/presence-phase1/`). Full table: `results/summary/presence/presence.md`; reasoning: DL-086, final runs: DL-092.

**What presence costs the cloud.** Presence ran on top of the Phase 1 incident mix at a fixed 400 ops/s. With 0 to 6,000 users registered, refreshing every 10 s, it added up to 648 committed writes a second, 1,027 log entries a second in all.
- **Incident latency did not rise.** Its median stayed at 12.3–13.3 ms, and its p99 fell from 31.4 to 25.6 ms.
- **Presence writes take 11 ms** at the median and 22–23 ms at p99, like any other write on the commit path.
- **Decision 1 stands:** sending presence through the log costs nothing measurable at these loads, so the batching fallback was not built.

**Convergence and agreement.** A committed presence entry is applied by the last of the three nodes a median of about 3 ms after the first, and 7–10 ms at p99. Over 474,000 entries, every one was applied by all three nodes with the same outcome. Discovery queries answered by a node take 3.1 ms at the median and 3.9–4.0 ms at p99.

**Under failure.** With the coordinator silenced for 10 s during presence churn:
- about 3,200 presence writes were committed during each silence (16,128 over the five runs);
- failover took 0.7 s (± 0.3 over the seeds), close to Phase 1's 0.5–0.67 s;
- the woken node caught up about 7,100 entries in 0.25 s and then agreed with the others on every entry;
- the sweep had no false suspicions.

**Limits.**
- The log is kept in memory, so node memory grows by about 48–69 MB a minute at these rates. A single run of the cluster is therefore bounded to tens of minutes; long-lived operation would need log compaction.
- Discovery answers come from one node's applied state and may miss a write committed in the last replication round. The end-to-end test observed this right after a burst of registrations.
- One incident rate (400 ops/s) was combined with presence; the Phase 1 sweeps cover the other rates without it.

## 6. Test plan additions (workstream A)

| Requirement | Automated test | Live |
|---|---|---|
| Presence through the log; same directory on all nodes | `phase2_localhost.rs`: 200 users registered by the real client, digests equal on three real nodes | demo step 6, `rm-ctl directory` |
| Discovery by zone and capability, same answer everywhere | `phase2_localhost.rs` (client discovery and `find` on every node); C's `cases.rs` | demo step 6, `rm-ctl find` |
| Server failure and state reconstruction for the directory | `phase2_localhost.rs`: node silenced 3 s under churn agrees at a checkpoint after rejoining, and at rest; C's replay tests | presence sweep `u3000-fail` |
| Wrong client clocks cannot affect others | `directory/tests/clocks.rs` (two fast users; a fast third of all users; a vanished majority still pruned) | — |
| Catch-up read is exact | `incident/tests/changes.rs` (model check through random writes and prunes; paging never splits an entry); `a_reconnecting_client_catches_up_with_changes_since` over sockets | E's offline scenario |
| Digest checkpoints comparable across nodes | `directory/tests/checkpoints.rs`; `rm-ctl` unit tests | `rm-ctl directory` under load |
| Measurement pipeline | `analysis/test_presence.py`; `experiments/test_run_sweep.py` | presence sweep |

## 7. Libraries and our own work, Phase 2 additions

No new library. Designed and written by the team:
- the replicated directory and its rules for time, duplicates and expiry (C, with A's review fixes);
- the catch-up index and read;
- digest checkpoints and the operator commands;
- the presence workload and its analysis.

## 8. Design decisions that changed in Phase 2

| Plan decision | What we did | Entry |
|---|---|---|
| 1. Directory writes through the log | Kept: ordinary writes on the Phase 1 path. Refresh batching, the fallback, was not needed: no measurable cost up to 648 presence writes/s (Section 5). | DL-078, DL-086 |
| 2. Expiry from a clamped committed clock | Changed by C: capped by the user's own expiry and the other writers' times. Then changed by A after review: medians over a window that grows with the directory, because the second-highest time let two fast clocks prune every honest record. | DL-079, DL-085 |
| 3. Newer incarnation replaces | Changed: incarnations are random, so the client's timestamp decides; a late request from an old run is ignored even after a lapse. | DL-080, DL-085 |
| 4. Presence outside the snapshot | Kept. | DL-078 |
| A: `rm-ctl directory` | Comparing live digests fails under churn; added checkpoints at fixed log positions. | DL-083 |
| A: catch-up read | Added a per-zone change index rather than whole-zone reads. | DL-082 |
| Wire format | `PROTOCOL_VERSION` 4: the presence and catch-up types change the encoding. | DL-082 |

## 9. Contribution (Abdallah Afifi, workstream A)

To be completed in the report's contribution section:
- Phase 2 plan.
- Catch-up read and change index.
- Digest checkpoints, `rm-ctl directory` and `rm-ctl find`.
- Presence workload.
- Integration of workstream C, with the review fixes in DL-085.
- End-to-end tests.
- Presence sweep and analysis.
- Demo step 6.
- This report section.
