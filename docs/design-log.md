# RescueMesh design log

One entry per decision. Never delete an entry; when a decision changes, add a new entry and mark the old one "superseded by". Each entry records the alternatives considered and the technical reason, because the final report must list decisions that changed and why.

Status values: proposed (one member), agreed (team), superseded.

---

## DL-001. Two election jobs: per-request executor and stable coordinator

- Date: 2026-10-04 (Phase 0 survey). Status: agreed.
- Decision: use a metric-keyed election (MWBE) to pick the executor of each request, and a separate quorum-based, epoch-fenced election for a long-lived coordinator.
- Alternatives: one algorithm for both jobs; full Raft with all requests through the leader; ring algorithms; plain Bully.
- Reason: the two jobs differ in frequency and in what matters (latency and load-awareness against safety). See survey Sections 6 and 7.5.

## DL-002. Survey design as submitted (baseline for later changes)

- Date: 2026-10-04. Status: superseded in part by DL-003 to DL-012.
- Decision, as submitted: any executor commits its result after one peer acknowledgment; "first committed result wins"; coordinator off the request path; static-ID tie-break; elapsed-time watchdog `T_w` for takeover; node states ACTIVE / SUSPECTED / SYNCING; donor named by the coordinator; coordinator picks the silenced node with a seeded random generator.
- Why it is being changed: a post-submission review on 2026-10-13 found the problems recorded in the entries below.

## DL-003. Commits are ordered by the coordinator in a replicated log

- Date: 2026-10-13. Status: agreed 2026-10-20 (proposed 2026-10-13).
- Supersedes: DL-002 "any executor commits after one peer ack" and "coordinator off the request path".
- Problem: the survey used a single "state version" for planning, recovery and the election key, but nothing ordered commits. Example: node 1 commits A through node 2 while node 2 commits B through node 3. Node 1 holds {A}, node 3 holds {B}; there is no version and no replay order.
- Decision: the executor sends its result to the coordinator, which assigns a sequence number, checks resource versions and replicates. The reply goes out after a majority holds the entry. The coordinator is on the commit path, not the compute path.
- Alternatives:
  - Version vectors with mergeable state. Keeps the coordinator off the path, but can only detect a double assignment after the fact. Kept for the Phase 2 offline layer.
  - Full Raft with the leader also executing. Rejected: concentrates compute on one node, which defeats the load-balancing experiments.
- Cost accepted: one extra message per request, commits pause during a coordinator election, and we now implement a small replicated log that the survey said it would avoid.
- Spec: `protocol-v2.md` Sections 3, 5.3, 7.

## DL-004. One result per request is enforced at the sequencer

- Date: 2026-10-13. Status: agreed 2026-10-20.
- Supersedes: DL-002 "first committed result wins".
- Problem: with two executors for one request, each could refuse the other's result (client never answered) or each could accept (two different plans). The determinism argument fails because the two may plan from different snapshots.
- Decision: the coordinator returns the existing result for any `reqID` already in its log. Stated as invariant I1.
- Alternative: resolve between peers by claim key on replication messages. Rejected: more rules, and still needs an order for cross-request conflicts.

## DL-005. Resource-version check at commit

- Date: 2026-10-13. Status: agreed 2026-10-20.
- Problem: two different requests planned from the same snapshot could both assign the same resource. Idempotency by request ID does not cover this.
- Decision: a plan carries the versions of the resources it read; the coordinator rejects it if any is out of date and the executor plans again. Stated as invariant I3.
- Alternative: lock resources during planning. Rejected: holds locks across a long computation and across a possible executor failure.
- Risk: high re-plan rate under contention. Measured and capped.

## DL-006. Agreed membership view; "suspected" is not a node state

- Date: 2026-10-13. Status: agreed 2026-10-20.
- Supersedes: DL-002 node states.
- Problem: each node ranked its own private idea of who was active. The epoch changed only on coordinator elections, so a returning non-coordinator still had a valid epoch and its claims were accepted. A silence shorter than the suspicion threshold never triggered a resync.
- Decision: the view `(viewNo, activeSet)` changes only through committed log entries. Claims carry `viewNo`. Heartbeats carry `viewNo` and `commitIndex`. An injected node always resyncs on wake-up.
- Alternative: gossip-style membership (SWIM). Rejected as unnecessary for three nodes that already share a log.

## DL-007. Takeover on view change, not on elapsed time

- Date: 2026-10-13. Status: agreed 2026-10-20.
- Supersedes: DL-002 watchdog `T_w`.
- Problem: under load a queued request looked like a dead executor, so the next node re-executed it and doubled the load. With cached scores, a silenced node's frozen score could keep it ranked first for every request until it was suspected.
- Decision: a short claim timeout `T_c` (a few round trips) covers "nobody claimed". A claimed request is taken over only when the claimer is removed from the view. The request table has states SEEN / CLAIMED / COMMITTED so a client retry cannot start a second execution.
- Alternative: keep `T_w` and tune it. Rejected: any value is wrong at some load.

## DL-008. Hash tie-break and local score correction

- Date: 2026-10-13. Status: agreed 2026-10-20.
- Supersedes: DL-002 static-ID tie-break.
- Problem: with quantised scores and a static-ID tie-break, one node receives every request when the cluster is idle. With scores cached for a heartbeat interval, all nodes agree on the same "best" node for the whole interval.
- Decision: tie-break by `hash(reqID, nodeID)`; add claims seen since a peer's last heartbeat to that peer's queue length.
- Alternative: fresh bids on every request. Kept as an optional comparison; costs six messages and a wait per request.

## DL-009. Score inputs made obtainable

- Date: 2026-10-13. Status: agreed 2026-10-20.
- Problem: client RTT is per client and cannot ride on server heartbeats; "normalised to [0, 1]" was undefined for queue length and service time; the failure-rate term was self-reported.
- Decision: the client measures RTT per server and sends it in the request; cluster-wide caps `Q_MAX`, `S_MAX`, `R_MAX` define normalisation; the reliability term is the heartbeat miss ratio observed by the ranking node.

## DL-010. Coordinator election details

- Date: 2026-10-13. Status: agreed 2026-10-20.
- Problem: with one node silenced, the two remaining nodes could both stand in the same epoch and refuse each other, with no retry rule. The survey also said both that a new leader must wait for the old lease and that failover takes detection plus two round trips.
- Decision: candidacy delay ordered by ID plus random jitter; random backoff and a new epoch on failure; vote key `(lastEntryEpoch, lastSeq)`. Safety comes from the majority rule and the epoch, because every coordinator action is a log entry; the lease only makes a cut-off coordinator stop sooner. No lease wait before the new coordinator acts.
- Alternative: lease-based safety. Rejected: adds a clock assumption we do not need.

## DL-011. Fault injection through the log

- Date: 2026-10-13. Status: agreed 2026-10-20. Open question for the instructor.
- Supersedes: DL-002 seeded generator held by the coordinator.
- Problem: repeatability broke when the coordinator changed; nothing prevented silencing a node while another was still syncing; no way to target a specific node for the required demo.
- Decision: victim and duration are derived from `hash(seed, k)`, with the counter `k` in replicated state; injection only when all three nodes are active; an operator `SILENCE` command for targeted injection.
- Open: the project description says the servers "elect" the machine to silence. Ask whether a deterministic choice committed by the elected coordinator satisfies this, or whether a bidding round is expected.

## DL-012. Recovery completes when the node applies its re-admission entry

- Date: 2026-10-13. Status: agreed 2026-10-20.
- Supersedes: DL-002 "matches the donor's committed version at the time of the check" and "donor named by the coordinator".
- Problem: under sustained load the donor's version keeps moving; rejoin blocked whenever a coordinator election was running.
- Decision: the joining node takes the missing suffix (or snapshot) from any active node while buffering live entries; the coordinator re-admits it with a `VIEW` entry; the node is active when it applies that entry.

## DL-013. Evaluation baselines and method

- Date: 2026-10-13. Status: agreed 2026-10-20.
- Supersedes: survey Section 7.8 baselines.
- Problem: plain Bully and a per-request ring are easy to beat and cannot show that a metric election is better than a zero-message policy.
- Decision: baselines are random, hash, round-robin, two-choices and always-highest-ID. Failover is measured as a latency excursion. Fairness uses busy time. Five or more seeds with confidence intervals. One failure detector (φ-accrual); the ring baseline and the second detector are dropped to fit the Phase 1 schedule.

---

Entries DL-014 to DL-029 settle the decisions left open by `protocol-v2.md` Section 13. Agreed by the team on 2026-10-20 with the instruction to prefer the robust option where there was a choice. The shared types, traits, config and event schema they describe are implemented in `crates/proto`.

## DL-014. Transport: TCP for messages, UDP for heartbeats, application-level acknowledgment

- Date: 2026-10-20. Status: agreed.
- Decision:
  - TCP between clients and nodes and between nodes, one connection per peer, frames prefixed with a 4-byte length (limit 16 MiB).
  - Heartbeats are UDP datagrams of at most 1200 bytes, sent from a dedicated thread.
  - Every node-to-node message has a per-peer sequence number. Every message carries a cumulative `ack_up_to`; unacknowledged messages are retransmitted every `retransmit_ms` until acknowledged or until the peer leaves the view. A bare `Ack` goes out after `ack_delay_ms` when there is nothing else to send.
  - Client "multicast" is one send to each of the three addresses; IP multicast is not used (see DL-026).
- Alternatives: everything over TCP; everything over UDP with our own reliability; one acknowledgment message per message.
- Reason:
  - Heartbeats on their own socket cannot queue behind large replication messages, and losing one is harmless.
  - A silenced node still accepts TCP data and drops it inside the process, so delivery must be confirmed by the application.
  - Cumulative acknowledgments piggybacked on normal traffic add no messages in steady state, so the per-request message counts in Section 6.2 of the survey still hold.

## DL-015. Wire format: postcard, with JSON for debugging

- Date: 2026-10-20. Status: agreed.
- Decision: message bodies are encoded with `postcard` 1.x. `run.wire_format = "json"` switches every process to JSON for debugging. Every frame and heartbeat carries `PROTOCOL_VERSION`; mismatched versions are dropped and logged.
- Alternatives: bincode; protobuf; JSON only.
- Reason: postcard's 1.x wire format is documented and declared stable, it is compact, and it works directly with `serde`. Protobuf would add a schema compiler for no benefit inside one Rust code base. JSON alone is several times larger and slower to parse at tens of thousands of requests.

## DL-016. Rust stack and toolchain

- Date: 2026-10-20. Status: agreed.
- Decision:
  - `tokio` for asynchronous I/O, `serde` for serialization, `clap` for command lines, `toml` for configuration.
  - The event log is written by our own code, not a logging framework, so its format is exactly the schema in DL-028.
  - The compiler is pinned to Rust 1.99.1 in `rust-toolchain.toml`, edition 2024, and `unsafe` code is forbidden.
  - CI runs formatting, clippy with warnings as errors, and all tests on every push.
- Reason: these libraries do I/O plumbing and parsing only, so none of them hides a mechanism being assessed (project description p. 8). A pinned compiler means all six machines build the same binary behaviour.

## DL-017. Cloud-node parallelization model

- Date: 2026-10-20. Status: agreed.
- Decision:
  - One asynchronous task per connection.
  - A single **core task** owns all protocol state: the log, commit position, view, epoch, request table and peer scores. Other tasks talk to it through channels, so the core needs no locks.
  - Planning runs on a bounded pool of (cores − 1) threads by default (`planner.worker_threads`). Planning threads receive an immutable snapshot and return a result to the core; they never touch shared state.
  - When the planning queue is full (`planner.queue_capacity`), the node replies `Busy` and the client backs off.
  - Heartbeats are sent and received on a dedicated OS thread.
- Alternatives: shared state behind locks; one thread per request; planning on the asynchronous runtime.
- Reason: a single owner makes the protocol state easy to reason about and test. A bounded pool gives backpressure and the queue length the score needs. Keeping heartbeats off the busy threads prevents false suspicion under load.

## DL-018. Client parallelization model

- Date: 2026-10-20. Status: agreed. Open question for the instructor.
- Decision: on each client machine the frontend starts K operating-system processes, each running M simulated users as asynchronous tasks (for example 20 × 50). Each user has its own `ClientId` and sequence numbers.
- Alternative: one operating-system process per simulated user.
- Reason: thousands of separate processes would exhaust client-machine resources before the servers saturate, and the measurements would then describe the clients. Open: confirm that a user as a task inside a process satisfies "simulated user processes".

## DL-019. Operations and read semantics

- Date: 2026-10-20. Status: agreed.
- Decision:
  - The operations are `ReportIncident` (runs the planner), `OfferResource`, `UpdateResource` and `Query`.
  - Every operation that changes state follows the same claim, propose and commit path.
  - Queries are answered by any node from its applied state and may be slightly behind the coordinator. This is documented as the read consistency of Phase 1.
- Alternative: route reads through the coordinator for up-to-date answers. Rejected for Phase 1: it puts the coordinator on every read and is not needed by any required scenario.

## DL-020. Planning algorithm

- Date: 2026-10-20. Status: agreed. Owner: Youssef.
- Decision:
  - Campus map: a synthetic weighted graph of 30 zones; shortest paths by Dijkstra.
  - Priority: an integer weighted sum of severity, age (relative to the request's own timestamp), distance, resource availability and responder capability.
  - Assignment: the Hungarian algorithm over the top-K pending incidents and the available resources. Its cost grows about as K³, so `planner.top_k` is the cost knob.
  - Output: priority, assignments and a route.
- Determinism rules: integer arithmetic only, ties broken by ID, `BTreeMap` for all collections that are iterated, no clock or random numbers.
- Alternatives: greedy assignment (too cheap to load the servers); a linear-programming solver (a library would hide the computation and is hard to make deterministic).

## DL-021. Identifiers

- Date: 2026-10-20. Status: agreed.
- Decision:
  - `NodeId` 1–3.
  - `ClientId` = (client machine, process, user).
  - `ReqId` = (`ClientId`, incarnation, sequence number), where the incarnation is random at process start.
  - An incident's or resource's ID is the `ReqId` of the request that created it.
  - Node-to-node messages carry `MsgId` = (sender incarnation, per-peer counter).
- Reason: this satisfies "every state-changing operation has an unambiguous identifier" without any central allocator, and a restarted client can never reuse an ID.

## DL-022. No snapshots in Phase 1

- Date: 2026-10-20. Status: agreed.
- Decision: the whole log stays in memory and a rejoining node catches up from the log alone. Snapshot transfer is a stretch goal.
- Reason: a run of tens of thousands of entries fits easily in memory, and this removes the riskiest part of rejoin from the critical path.

## DL-023. Determinism rules for anything nodes compare

- Date: 2026-10-20. Status: agreed.
- Decision:
  - Cross-node hashes use 64-bit FNV-1a over an explicit byte encoding, pinned by tests (`proto::hash`). Rust's `DefaultHasher` is never used for these, because it is not guaranteed stable across versions.
  - Load metrics, score weights and quantization are integers in thousandths, so every node computes the identical claim key.
  - `Ranker` and `Planner` implementations are pure functions of their inputs. Policies that look random draw from the request hash, never from a random-number generator; round-robin derives its position from the request ID.
  - The fault-injection victim, duration and interval come from `hash(seed, k)`.
- Reason: two nodes that disagree on a ranking produce competing claims, and two nodes that disagree on a plan break the determinism the project description asks for. These rules remove both sources of disagreement.

## DL-024. Starting values for timeouts and caps

- Date: 2026-10-20. Status: agreed. To be tuned by measurement; later changes get their own entries.
- Values (all in `proto::config` defaults):

| Parameter | Value |
|---|---|
| Heartbeat interval | 100 ms |
| Failure detector | φ threshold 8; timeout clamped to 300–1000 ms |
| Claim timeout | 3 × peer RTT, at least 20 ms |
| Candidacy delay | 150 ms × (3 − node ID) + 0–150 ms jitter |
| Election back-off | 150–300 ms |
| Coordinator lease | 250 ms |
| PROPOSE retry | 200 ms |
| Re-plans per request | at most 3 |
| Retransmit / bare-ack delay | 100 ms / 20 ms |
| Client timeout | 2 s initially, then 3 × observed p99; backoff × 2 with jitter; at most 4 retries |
| Score caps | queue 64, service time 500 ms, RTT 50 ms |
| Score weights | 200 each (thousandths) |
| Quantization | 50 thousandths (0.05) |
| Planner | 30 zones, top_k 100, queue capacity 256 |

- Change from the proposal: the lease is 250 ms, not 300 ms, so it is strictly shorter than the shortest detection timeout. A cut-off coordinator then always stops acting before a peer can suspect it. `Config::validate` enforces this and the other relations below.
- Enforced relations: detection floor ≥ 2 heartbeats; lease < detection floor; score weights sum to 1000; quantum divides 1000; injection duration ≤ 20 s; injection interval > longest injection.

## DL-025. Fault-injection schedule

- Date: 2026-10-20. Status: agreed.
- Decision: the next injection follows 45–75 s after the previous one; the duration is uniform in 1–20 s; both are drawn from `hash(seed, k)`. Injection is off by default and enabled per experiment. The interval must exceed the longest duration, so a node has time to rejoin before the next silence.
- Reason: several failures per run, without the system being degraded most of the time, and every fault sequence replayable from the seed.

## DL-026. Deployment on six machines: clocks and multicast

- Date: 2026-10-20. Status: agreed.
- Decision:
  - All six machines run chrony against the same source. Each process logs its measured clock offset at the start and end of a run (`clock_offset` event).
  - Each process logs its hardware once (`machine_info` event).
  - IP multicast is not used anywhere (DL-014).
- Reason: failover timelines combine events from several machines, so clock error must be measured to be corrected or bounded. Campus networks often block multicast.

## DL-027. One shared configuration file, validated at start-up

- Date: 2026-10-20. Status: agreed.
- Decision:
  - One TOML file is used unchanged on all six machines; each process learns its own identity from the command line.
  - Unknown fields are rejected, so a misspelled setting fails loudly instead of silently taking the default.
  - Every binary calls `Config::validate`, which reports all violated constraints at once.
  - Templates: `config/cluster.example.toml` for the lab and `config/local.toml` for one machine.

## DL-028. Event-log schema

- Date: 2026-10-20. Status: agreed. Owner: Sara (consumer), everyone (producers).
- Decision:
  - One JSON object per line, one file per process.
  - Common fields: wall-clock and monotonic timestamps, run ID, machine, node, event kind and request ID.
  - Kind-specific fields are flattened into the same object, and the event kinds are a fixed list in `proto::event::EventKind`. New kinds are added at the end; existing kinds are never renamed.
  - Every process writes a resource sample once per second.
- Reason: every number in the report must be computable from these files alone, so the schema is fixed before anyone writes code that emits events.

## DL-029. State ownership

- Date: 2026-10-20. Status: agreed.

| State | Owner | Changed by |
|---|---|---|
| Log, commit position, view, epoch | Replication core (Abdallah) | the core task only |
| Request table, peer scores | Selection (Joudy) | the core task, through the selection module |
| Incidents, resources, assignments | State machine (Youssef) | applying committed entries only |
| Connections, retransmission buffers, heartbeat history | Transport (Hanna) | transport tasks and the heartbeat thread |
| Client sequence numbers, RTT estimates | Client middleware (Sara) | the client process |

- Reason: the project description asks for state ownership to be defined explicitly (p. 6), and a single owner per piece of state is what makes the single-core-task model of DL-017 work.

---

Entries DL-030 to DL-037 record decisions made while implementing workstream A (`crates/replication`), 2026-10-20.

## DL-030. Rejoin catches up through the coordinator, not a donor

- Date: 2026-10-20. Status: agreed. Supersedes the donor part of DL-012.
- Decision: the coordinator replicates its log to all three nodes, members of the view or not, so a returning node receives what it missed through the normal `Append` stream and log repair. `Join` only asks to be re-admitted to the view; the `JoinData` message is removed.
- Alternative: a donor chosen among the active nodes sends the missing suffix (DL-012).
- Reason: one replication path instead of two, and it is the path every other test already exercises. The donor's only advantage was that catch-up could proceed during an election. Without a coordinator nothing can commit, so re-admission has to wait for one anyway.

## DL-031. A coordinator that loses its lease becomes a follower, not SYNCING

- Date: 2026-10-20. Status: agreed. Changes protocol Section 7, step 8.
- Decision: on a higher epoch or an expired lease, the coordinator steps down to follower. A node's status changes only when it applies a view that excludes it, or when it wakes from an injected silence.
- Reason: with SYNCING as a separate trigger, a coordinator that was briefly cut off but never removed from the view would need a re-admission it cannot get, because it is already a member.

## DL-032. When a node is ACTIVE

- Date: 2026-10-20. Status: agreed.
- Decision: a node is ACTIVE when it is in the latest view it has applied, and it has applied the commit position it learned from the coordinator after its last silence. At start-up that position is 0.
- Reason: this covers both rejoin cases with one rule. After a short silence the node never left the view and only needs to catch up. After a long one it was removed and the re-admission entry proves it caught up.

## DL-033. A SYNCING node may stand for coordinator after an extra delay

- Date: 2026-10-20. Status: agreed. Refines protocol Section 7.
- Decision: SYNCING nodes wait an extra `2 × fd_max_ms` before standing, instead of never standing.
- Reason: if they never stood, a cluster in which the only reachable nodes are SYNCING would never elect a coordinator. Safety does not depend on this rule, because the pre-vote and vote checks already refuse a candidate whose log is behind.

## DL-034. Coordinator keep-alives and prompt commit notices

- Date: 2026-10-20. Status: agreed.
- Decision:
  - The coordinator sends each peer an `Append` every `heartbeat_ms`, empty if there is nothing new. This doubles as retransmission of anything unacknowledged and renews the lease.
  - When the commit position advances and no `Append` has gone to a peer within `heartbeat_ms / 10`, one is sent.
  - The core does not read UDP heartbeats. It takes the failure detector's verdicts through `set_suspected`.
- Reason: without the prompt notice, followers learned of commits up to 100 ms late, which delayed reads and view changes. The first scenario test exposed this.

## DL-035. The coordinator enforces view membership at commit

- Date: 2026-10-20. Status: agreed.
- Decision: a proposal whose executor is not in the coordinator's latest view is refused with the new outcome `ProposeOutcome::NotInView`.
- Reason: this enforces invariant I5 at the single point every result passes through, rather than trusting each executor's own view.

## DL-036. The majority is always two of the three nodes

- Date: 2026-10-20. Status: agreed.
- Decision: commit and election count acknowledgments from any two of the three nodes, members of the view or not. The view decides only who may execute requests.
- Reason: changing the voting set as the view changes would require Raft's joint-consensus reconfiguration, and nothing in the project needs it. A SYNCING node holds real log entries, so its acknowledgment is as good as anyone's.

## DL-037. How workstream A is tested

- Date: 2026-10-20. Status: agreed.
- Decision: the core performs no I/O and reads no clock, so it is tested in three layers:
  - Rule tests (`tests/rules.rs`): one node driven with hand-written messages, checking the election, commit and fencing rules one at a time.
  - Scenario tests (`tests/scenarios.rs`): three nodes on a loss-free simulated network, one test per behaviour: failover, fencing, lease, rejoin, injection, duplicates, stale plans.
  - Randomized simulation (`tests/simulation.rs`): loss up to 5%, duplication, delays up to 15 ms, competing executors, scheduled injections and random isolations, including runs that lose the majority. Every run checks invariants I1–I5, agreement of committed logs, one coordinator per epoch, and that executors never receive two different results. After a quiet period it checks that the cluster has converged.
- Evidence on 2026-10-20:
  - All tests pass, including 2,000 randomized runs (`SIM_SEEDS=1000`).
  - Eleven deliberately broken versions of the core (no version check, no duplicate check, the Raft "Figure 8" commit rule, votes or pre-votes ignoring log freshness, no log matching, no view check, no lease, no catch-up wait) are each caught by at least one test.

## DL-038. Executor selection: details settled while implementing workstream C

- Date: 2026-10-21. Status: agreed (integration review, 2026-11-02) (C), for review by B.
- Context: `crates/selection` implements protocol Section 5 and the baselines of Section 10. The protocol leaves the following points open; each is decided here.
- Decisions:
  - **Unknown client RTT.** Until the client has measured its round trip to a node, the RTT term for that node is the cap (1000 thousandths). A node the client has never heard back from ranks as the furthest away. When no RTT is known for any node, the term is equal for all and has no effect.
  - **Quantization rounds down.** Scores 0.200 to 0.249 are all step 4 with the default quantum of 0.05.
  - **Fresh bids reuse the MWBE ranker.** `MwbeBids` ranks with the same key as `MwbeCached`; only the source of the scores differs. Collecting a bid per request is a runtime concern and stays optional (Section 10).
  - **Baselines.** `random` is a per-request permutation by `hash(reqID, nodeID)`; `hash` puts node `hash(reqID) mod n` first and the rest in ring order; `round-robin` cycles through the nodes per client incarnation from a hashed offset, so different clients do not start on the same node; `two-choices` takes the lower MWBE key of two nodes drawn from the request hash; `highest-id` always puts the highest ID first (plain Bully, no balancing).
  - **Competing claims use the MWBE key under every policy.** A claim always carries the MWBE key, so two competing claims are resolved the same way whatever the policy. Under MWBE the first-ranked node always holds the lowest key.
  - **A claim may arrive before the request.** The client sends to all three nodes, so a peer's claim can overtake the request. The row is created as CLAIMED and the request is stored when it arrives, in case the claimer later leaves the view.
  - **Own claims survive SYNCING.** A node that is SYNCING but still in the view keeps its claims, because the other nodes still see it as the claimer and the coordinator accepts proposals from view members. It aborts its claims only when it applies a view that excludes it.
  - **Acknowledged requests are ignored.** A request with `seq ≤ ackedUpTo` is a stray retry of something the client already has; rows at or below `ackedUpTo` are dropped.
  - **Queries bypass selection.** Read-only requests are answered from applied state by the runtime (DL-019) and never enter the request table.
  - **Rank-1 hint.** The node passed to `Core::set_rank1_hint` is the view member with the lowest quantized load score, ignoring client RTT, ties to the lower ID.
  - **Load knob.** A CPU burner (`selection::knob::CpuBurner`) burns a chosen share of a chosen number of cores in 10 ms busy/idle cycles. It affects the score only through measured CPU and slower planning, as real load would.
- Evidence: unit tests for the score (including the worked example), every policy (each returns a permutation of the view, is deterministic, and an idle cluster spreads requests), the request table, claim timeouts, competing claims, takeover on view change, retries, acknowledgment clean-up and the local correction; plus a three-node simulation that delays claims up to twice the claim timeout over 20 seeds and four policies, and checks that all nodes agree on exactly one executor per request.


---

Entries DL-039 to DL-045 record decisions made while implementing workstream E (`crates/client`, `crates/loadgen`, `analysis/`, `experiments/`). Numbered separately so they merge cleanly with the other workstreams' entries; renumber when merging if the team prefers.

## DL-039. One connection per node per process, shared by all simulated users

- Decision: a client process holds three TCP connections (one per cloud node) and multiplexes every user's requests over them. Replies are matched to waiting requests by `ReqId`.
- Alternative: three connections per simulated user.
- Reason: 1,000 users per machine would need 3,000 sockets and tasks, and the client machine would saturate before the cloud (DL-018). Nodes see fewer, busier connections, which is also how a real frontend behaves.

## DL-040. Client RTT is measured by TCP handshake probes

- Decision: every ~2 s the client times a fresh TCP connect to each node and keeps an exponential average (weight 1/4). That value goes into `ClientReq::rtt_us`.
- Alternatives: reply latency (includes planning time and exists only for the one node that replied); a ping message (needs a new `proto` message).
- Reason: the handshake is completed by the node's kernel, so it measures the network path and is not inflated by the node's load, which is what the score's communication-delay term should see. Limitation: it cannot see a silenced process (DL-014: the kernel still accepts). Silence is handled by the failure detector and by retries.

## DL-041. Retry policy details

- Decision: same `ReqId` on every attempt; all three nodes get every attempt. Timeout = 2 s until 200 single-attempt samples exist, then 3 x the p99 of the last 4,096 first-attempt latencies (clamped to 100 ms..30 s), times `backoff_factor`^attempt, with +-25% jitter. A `Busy` or `Error` reply cuts the wait short and resends after 50 ms x factor^attempt (50-150% jitter). At most `max_retries` resends; then the request is reported as `gave_up`.
- `acked_up_to` is a gap-free watermark: the highest n with replies for every seq 1..=n. A given-up request leaves a gap on purpose, so nodes keep its request-table row.
- Latency is measured on the client's own clock from the first send to the first `Ok` reply, so a failover shows up as retried requests with high latency, which is what a user experiences.

## DL-042. Event fields added by the client

- `client_send`/`client_reply`/`client_retry` carry `phase` (`warmup`, `measure`, `cooldown`) and `op`. `client_reply.latency_us` is from the first send; `attempt_latency_us` from the latest send. Outcomes: `ok`, `busy`, `error`, `gave_up` (no `from`). `resource_sample` from a client process adds `cpu_core_permille`, `submitted`, `completed`, `gave_up`, `dropped_client`; the frontend's has `scope = "machine"`. `clock_offset` adds `when` (`start`/`end`).
- Clock-offset convention (everyone who logs `clock_offset` must follow it): `offset_ns` is positive when the machine's clock is ahead of the reference; corrected = local - offset.

## DL-043. Workload: seeded mix, open and closed loop, explicit phases

- Decision: each user draws operations from `hash(seed, machine, process, user)`, so the sequence is the same in every run (which resource an update targets depends on which offers have completed). Open loop: Poisson arrivals on a drift-free schedule, dropped and counted when a process has `max_inflight` outstanding. Closed loop: one outstanding request per user plus optional exponential think time. All processes share one wall-clock `start_at`; warm-up, measured window and drain are fixed from it, and requests are classified by the phase in which they start.
- Reason: open loop for latency curves (a slow system cannot slow the offered load, so there is no coordinated omission); closed loop for peak throughput. `dropped_client > 0` is reported as a warning because it means the client machine limited the load.

## DL-044. Statistics

- Decision: percentiles are computed per run from every measured request; confidence intervals are the 95% Student-t interval over the per-seed values (at least five seeds). Failover time = from the start of the silence until the 0.5 s-window p99 of completions stays within max(1.5 x baseline, baseline + 5 ms) for 2 s; baseline = median window p99 over the 10 s before. Empty windows count as breaches. Also reported: time to the committed `VIEW` removal, recovery time (end of silence to `active`), retries during the excursion.
- Reason: runs are the independent samples; pooling requests across a run would give far too narrow intervals because requests within a run are correlated.

## DL-045. A stand-in cloud for client-side development

- Decision: `client::testkit::StubCluster` (and the `rm-stub` binary) speaks the real client protocol with a fixed service time, a bounded worker pool, `Busy` replies and silencing on the real seeded schedule. It writes node-side events so the analysis can be exercised end to end.
- Reason: the load generator, retry logic and analysis had to be tested before the nodes exist (M1). It is a test fixture; its numbers are never reported.

---

Entries DL-046 and DL-047 come from the review of the `selection` branch before it was merged, 2026-10-29.

## DL-046. Claims are kept per claimer, and valid while the claimer stays in the view

- Date: 2026-10-29. Status: agreed (integration review of workstream C). Refines DL-038 and protocol invariant I5.
- Problems found:
  - Each node kept only the lowest claim it had seen. A survivor that held a removed node's claim discarded a successor's higher claim, then took over after the view change and claimed too. In a reviewer's simulation, half of staggered view changes ended with two nodes executing the same request and disagreeing on who held it.
  - A claim carrying an older view number was ignored even when its sender never left the view. Every view change therefore produced competing executions for requests claimed just before it.
- Decision:
  - Each request row keeps every valid claim it has received, by claimer. The executor is the lowest key among them.
  - When a view change removes the executor, the lowest remaining claim takes over; that node resumes executing if it had aborted. Only when no claim remains is the request ranked again.
  - A claim is valid if its sender has been in the view continuously since the view number the claim carries. A claim from a view this node has not applied yet is kept and checked when that view is applied.
- Safety: the coordinator still refuses results from executors outside its current view (DL-035), and its duplicate check (I1) makes any remaining double execution harmless.
- Evidence: regression tests for staggered takeover and for resumed execution fail on the previous code and pass now. There are also tests for claims from continuing members, re-admitted members and not-yet-applied views.

## DL-047. The missed-heartbeat term is off by default

- Date: 2026-10-29. Status: agreed (integration review). Changes the DL-024 default weights.
- Problem: the score's reliability term `f` is each node's own count of a peer's missed heartbeats (protocol Section 5.1). Different nodes therefore rank from different inputs, which breaks the determinism rule of DL-023. A reviewer measured disagreement on 38 of 1,000 requests from a 5% miss rate seen by one node. Every disagreement costs a competing claim or a claim-timeout stall.
- Decision: the default weights are now 250 for queue, CPU, service time and client RTT, and 0 for missed heartbeats. The term stays in the code and the config for experiments.
- Reason: an unreliable node is already handled by the failure detector and removed from the view. A per-node opinion adds no protection and costs agreement.
- Alternative for later: carry the client's per-node failure ratio in the request, next to its RTTs. Every node would then see the same value, and it would match the spec's "communication reliability with the originating client". This needs a field in `ClientReq`.

---

Entries DL-048 and DL-049 come from the review of the `client-loadgen` branch before it was merged, 2026-10-29.

## DL-048. `ackedUpTo` counts given-up requests as finished

- Date: 2026-10-29. Status: agreed (integration review of workstream E). Refines protocol Section 5.2.
- Problem: the client's watermark counted only answered requests. One given-up request left a permanent gap, so for the rest of the run that user's `ackedUpTo` never advanced. Nodes could never forget its rows, and the client's set of out-of-order completions grew without bound. In the first stand-in run 12% of requests gave up, so almost every user would stall in a failure experiment.
- Decision: `ackedUpTo` is the highest sequence number such that the client is finished with every request up to it, answered or given up. The client never sends a given-up request again.
- Safety: a late execution of a given-up request is still harmless. The coordinator commits at most one result per request (I1), and selection keeps a per-incarnation high-water mark so a delayed copy is not executed again after its row is gone (DL-046).

## DL-049. Failover time is measured from the first out-of-band window

- Date: 2026-10-29. Status: agreed (integration review). Corrects the failover definition of DL-044.
- Problem: the analysis took the failover time as the first point after the silence where 2 s of windows were back in band, searching from the silence itself. When the latency spike started 2 s or more after the silence, which is typical (client timeout, failure detection, view change), the windows before the spike counted as recovery. The result was 0 s and "no excursion" for exactly the worst failovers; the first stand-in summary already contained one such row.
- Decision: recovery is searched for only after the first out-of-band window. `no_excursion` means no window after the silence was out of band. The hold is set in seconds (`hold_s`, 2 s), not in windows, so changing `--window-ms` keeps the 2 s rule. `retries_during` counts requests that needed a retry, not retry events.
- Evidence: a new test with a spike starting 2.5 s late fails on the previous code and passes now. A no-spike test checks the other branch.

---

Entries DL-050 and DL-051 close the minor items left from the 2026-10-29 integration review.

## DL-050. Under a baseline policy, competing claims follow the policy's ranking

- Date: 2026-10-29. Status: agreed. Supersedes the "competing claims use the MWBE key under every policy" point of DL-038.
- Problem: claims always carried the MWBE load key. Under a baseline (random, hash, round-robin, two-choices, highest-ID), suppose the node the policy ranked first was busy and the next node timed out and claimed too. The less loaded claimer then won. The baselines quietly leaned towards load balancing, which flatters them in the comparison with MWBE.
- Decision: under MWBE the claim key is still the quantized load score. Under every other policy it is the claimer's position in the policy's ranking (0 for first), with the same hash tie-break. The policy's own first choice therefore wins every competing claim.
- Evidence: a test with the random policy and a heavily loaded first choice fails under the old keys and passes now.

## DL-051. Load-generator timing: shared phase boundaries, latency from the scheduled arrival

- Date: 2026-10-29. Status: agreed. Refines DL-043 and DL-044.
- Decisions:
  - **Phase boundaries** (end of warm-up, end of measurement) are wall-clock times computed from the shared `start_at_ms`, not timers started when each worker begins. A worker that started late, for example after a slow connect, still measures the same window as every other worker.
  - **Open-loop latency** is measured from the request's scheduled arrival time, not from when the client got round to sending it. A busy client therefore cannot hide its own queueing delay, which would otherwise under-report the tail (coordinated omission). Closed-loop latency is unchanged.
  - **Resource figures** now show memory (client machines: used memory; cloud nodes: RSS) and network throughput in and out, computed as MB/s from the cumulative byte counters. A counter reset and a run of missing samples both show as gaps rather than as false spikes or straight lines.

## DL-052. The node's core task enforces the selector's runtime rules

- Date: 2026-10-29. Status: agreed. Owner: Abdallah (core-task wiring).
- Decision: `crates/node` gets a core task, `NodeTask`. It owns the replication core, the selector and the state machine, and talks to the planning pool through a small `PlanPool` interface that workstream D implements. Like the modules it drives, it performs no I/O and reads no clock, so it is tested in a deterministic simulator.
- Rules enforced:
  - **Never drop an `Execute`.** `PlanPool::submit` cannot refuse a job. A request already being planned is not submitted twice. A job aborted after its proposal was sent is kept, so its outcome is still answered.
  - **Reply `Busy` before selection.** A new write request, or a retry of one still unclaimed, that arrives while `PlanPool::is_full` is true is answered `Busy` and never reaches the selector. Retries of a request the selector holds as claimed or committed still go to the selector, which answers them without new planning work.
- Also:
  - Reads are answered from the state machine and never enter selection (DL-019).
  - A `Stale` outcome sends the request back to the pool with its attempt number. The planner returns `Refused` once the attempt exceeds `max_replans` (workstream D's rule).
  - Heartbeats older than the last one from the same process are dropped.
- Evidence: seven end-to-end tests with three full nodes and fake pools. Four deliberately broken versions are each caught: no Busy check, the Busy check skipped for new requests, `Execute` dropped when full, and no re-planning. A chaos test with message loss, injected silences, isolations and pools of 2 to 32 slots passes 50 seeds; every client gets exactly the committed result.

---

Entries DL-053 to DL-055 record decisions made while implementing workstream B (`crates/node`: `net`, `link`, `heartbeat`, `fd`, `runtime`), 2026-11-01.

## DL-053. Heartbeats and the φ-accrual failure detector

- Date: 2026-11-01. Status: agreed. Owner: Hanna. Implements Section 6 of the protocol and the detector values of DL-024.
- Decision:
  - Heartbeats are UDP datagrams sent every `timeouts.heartbeat_ms` from a dedicated OS thread (`node::heartbeat`), which also receives them and runs one detector per peer. The thread never waits for the core task or the planning pool. The core task refreshes the heartbeat's content (epoch, coordinator, view, commit, load) once per interval through a shared slot; the thread stamps its own sequence number `n`.
  - Detector (`node::fd`): sliding window of the last 100 inter-arrival times, normal model, `φ = −log10 Q((t − μ)/σ)`. Suspect when `φ > fd_phi_threshold`, which is the same as a timeout `T_d = μ + z·σ` with `Q(z) = 10^−threshold` (z ≈ 5.61 for φ = 8). `T_d` is clamped to `[fd_min_ms, fd_max_ms]` = 300–1000 ms. σ is kept at least a tenth of the heartbeat interval, so a perfectly regular LAN cannot make φ infinite. Until two samples exist, μ = the heartbeat interval and σ = a quarter of it.
  - **Rejoin.** A gap longer than `fd_max_ms` is never a sample. When a suspected peer is heard again its window is cleared and rebuilt, so a 20 s silence does not distort the estimate.
  - **Own silence.** While this node is silenced the thread sends nothing and drops what it receives. On waking it restarts every detector's timeout from now: the gap was its own.
  - The detector reports changes to the core task, which turns a suspicion into a `VIEW` entry (DL-006). The core's `suspect` event is enriched with `phi`, `silent_ms`, `timeout_ms` and `samples`, so detection time can be read from the logs without a second event kind.
- Alternatives: a fixed timeout (does not adapt to load or network); heartbeats on the async runtime or the core thread (planning load could delay them, the false-suspicion risk DL-017 exists to avoid).
- Evidence: unit tests for the tail function and its inverse, regular and erratic arrivals, the floor and the ceiling, rejoin, start-up and own-silence restart. On localhost (`crates/node/tests/runtime_localhost.rs`), a silenced follower is removed from the view about 250–280 ms after it went quiet, within the 300–1000 ms bound when measured from its last heartbeat; with every core saturated by planning threads (three nodes, each with as many spinning threads as cores, pools full), no node was suspected over a 6 s run.

## DL-054. Transport: threads, connections, preambles, acknowledgment

- Date: 2026-11-01. Status: agreed. Owner: Hanna. Implements DL-014; changes the "asynchronous task per connection" part of DL-017.
- Amends DL-014 in three ways, agreed at the integration review on 2026-11-02: two TCP connections per pair of nodes instead of one, retransmission with exponential backoff up to 1.6 s and bursts of at most 256 instead of a fixed `retransmit_ms`, and a cap of 4,096 unacknowledged bodies per peer. Above the cap the oldest bodies are dropped while the peer is still in the view; the replication core resends `Append`, `Propose` and `Join` and claims time out, so only a forwarded operator `Silence` can be lost.
- Decisions:
  - **Threads, not async tasks.** The node uses OS threads with blocking `std::net` sockets: one acceptor, one reader per inbound connection, one writer per peer and per client connection, the heartbeat thread, the core thread and the planning threads. With three nodes and a few dozen client processes per run (DL-039) this is under two hundred threads, well within what an OS schedules easily, and blocking code is simpler to reason about and to test. The single core task owning all protocol state (DL-017) is unchanged. `tokio` remains in use on the client side.
  - **One port, three kinds of connection,** told apart by the first four bytes: `RMP1` plus a node-id byte for a peer, `RMO1` for the operator tool, anything else for a client. A client frame starts with a 4-byte length of at most 16 MiB, whose first byte is 0x00 or 0x01, never `R`, so clients need no preamble and `crates/client` is unchanged.
  - **Two connections per pair of nodes,** one per direction: each node dials each peer for its own outgoing messages and reads incoming messages on the connections the peers dialed. A writer thread per peer reconnects with back-off (50 ms doubling to 1 s).
  - **Acknowledgment** (`node::link`): per-direction streams numbered from 1 under `msg_id.incarnation`; cumulative `ack_up_to` piggybacked on every envelope; a bare `Ack` with `n = 0` after `ack_delay_ms` if nothing else carried it; bare acks are never numbered, acknowledged or retransmitted. Receivers deliver each number once and accept out-of-order numbers (the protocol tolerates reordering; waiting for a gap would stall live traffic behind a retransmission).
  - **Retransmission** of the oldest unacknowledged messages after `retransmit_ms`, at most 256 per round, with the interval doubling up to 16 × `retransmit_ms` (at least 1 s) while nothing is acknowledged, and reset by any progress, a reconnect or waking from silence. A peer silenced for 20 s therefore costs a trickle, not a flood.
  - **Giving up on content.** "Retransmit until acknowledged or until the peer leaves the view" is implemented by turning queued bodies into `Ack` *fillers* that keep their numbers, when the peer leaves the committed view and when more than 4096 bodies are waiting. The receiver still gets every number, so its cumulative acknowledgment can advance; stale content (old votes, appends the core resends anyway) is not replayed.
  - **Peer restart** (outside the failure model) is detected from a new heartbeat incarnation, and the link to that peer then restarts its stream. Detecting it from stream incarnations instead could make two links restart each other forever.
  - **Silence switch** in the transport: inbound envelopes and client requests are read and dropped before they are acknowledged or delivered, nothing is sent, new outgoing messages are discarded, and TCP connections stay open, so the node looks exactly like a process that stopped responding.
  - **Replies** are routed by `ClientId` to the connection that last carried a request from that user.
  - **Operator channel:** after `RMO1`, one text command per line, `status` or `silence <1|2|3|coordinator|rank1> <ms>`; the answer is one line (`ok: …`, `error: …`, or the status as JSON). It needs no new types in `proto`. Status is answered even while the node is silenced, so the demo can watch it; a silenced node refuses `silence`. `rm-ctl` implements both commands, which `experiments/run_sweep.py` already calls.
  - **Shared code:** the node writes its event log with `client::EventLog` and takes its resource, machine and clock samples from `loadgen::sampler`, so every process logs the same way. Each node logs a `resource_sample` per second with `scope = "node"`, CPU, RSS, network bytes, queue length and the message counters (heartbeats, new messages, retransmissions, bare acks, duplicates, client requests and replies) needed for the overhead measurements, and a `clock_offset` every 30 s (nodes are killed at the end of a run, so there is no "end" sample).
- Evidence: unit tests for numbering, piggybacked and bare acks, backoff and the burst limit, stale acks, out-of-order delivery, fillers, the body cap, peer restart, and 1000 messages over a link with 30% loss in both directions (all delivered exactly once). Four localhost tests with real sockets: election and 60 client requests served by all three nodes; an operator silence detected, served around and rejoined; the coordinator silenced, a new one elected and the old one re-admitted; and no false suspicion under CPU saturation.

## DL-055. A placeholder planner until the incident service is merged

- Date: 2026-11-01. Status: superseded by DL-065 (the placeholder is kept for runtime stress tests only). Owner: Hanna (to be removed by Youssef).
- Decision: `node::dev` holds a minimal `StateMachine` and planning pool so `rm-node` runs end to end now. The planner follows the contract (pure, deterministic, read set recorded, `Refused` after `max_replans`) but plans no assignments. `rm-node --dev-spin-us N` burns N µs of CPU per plan for load tests. The runtime takes the state machine and a pool factory as parameters (`runtime::start`, `PoolFactory`, `PlanSink`), so workstream D replaces both in `crates/node/src/main.rs` and nothing else changes.
- Numbers measured with the placeholder are never reported.


---

Entries DL-056 to DL-061 record decisions made while implementing workstream D (`crates/incident`, `crates/node/src/workers.rs`), 2026-11-01. Owner: Youssef.

## DL-056. Planner details

- Date: 2026-11-01. Status: agreed (integration review, 2026-11-02). Refines DL-020.
- Decision:
  - **Priority** = 1000 × severity + 2 × seconds waited (capped at 600 s). Ten minutes of waiting is worth 1.2 severity levels, so age breaks ties within a level and can lift an old incident one level, no more.
  - Distance, responder capability and resource availability enter through the **assignment cost** of each incident–resource pair: walking distance on the campus map, plus 20 for the second-choice kind of responder (40 for the third), plus 30 per unit the resource is short.
  - **Leaving an incident unassigned** costs 100 000 + its priority. That is larger than any real pair, so an incident is always helped when a capable resource is free, and when two incidents want one resource the more urgent one gets it.
  - **Units needed**: 1 for severity 1–2, 2 for 3–4, 3 for 5. Each incident gets one responder.
  - **Capability**: a fixed table from category to responder kinds, best first (`incident::planner::capable`).
  - **Campus map**: a ring of 30 zones plus a chord to the zone five steps on, weights 1–9 from FNV-1a, so every node builds the identical map from the zone count alone.
- Alternatives: putting distance and availability into the priority as well. Rejected: the same quantities would be counted twice, and the plan would be harder to explain.
- Evidence: `crates/incident/tests/planner.rs` (more urgent wins, capability respected, units never over-given, determinism).

## DL-057. Plans re-dispatch waiting incidents; incidents are versioned at the coordinator

- Date: 2026-11-01. Status: agreed (integration review, 2026-11-02). Changes `replication::core` and the `PlanOutput::read_set` contract; Abdallah to review.
- Decision:
  - A report is planned as a fresh assignment of the top `top_k` open incidents, the new one always included, and **every incident the solution assigns is written**. An incident that found no help when reported is therefore picked up by a later plan.
  - The coordinator now versions **incidents as well as resources** (`versioned_ids` in `core.rs`), so two concurrent plans that both assign one waiting incident cannot both commit. `Snapshot::incidents` carries each incident's version.
  - The **read set is exactly the incidents and resources a plan writes**, with the versions it saw. Objects it only considered are left out.
- Alternatives:
  - Write only the new incident's assignment. Rejected: a waiting high-priority incident would win a resource in every later solve without ever being written, so that resource would sit idle until the incident expired.
  - Put every considered resource in the read set. Rejected: any commit that touches any resource would make every concurrent plan stale, which serializes commits and wastes most planning work.
- Reason: a change to an object a plan only considered can make the plan less than optimal, never invalid; I3 needs only the written objects unchanged.
- Evidence: `two_plans_writing_one_incident_cannot_both_commit` (replication) fails on the old coordinator and passes on the new; the real-planner chaos test (DL-061) finds incidents with two responders on the old coordinator and none on the new.

## DL-058. The planning snapshot holds open incidents only, and expired items are pruned

- Date: 2026-11-01. Status: agreed (integration review, 2026-11-02).
- Decision:
  - `Snapshot` holds every resource but only `Open` incidents, and no assignments. Full incidents and assignments are kept beside it for queries.
  - At every entry whose `seq` is a multiple of 1024, incidents and resources that expired more than 60 s before the latest client timestamp in a committed write are dropped from the snapshot.
- Reason: a planning thread holds an `Arc` of the snapshot, so applying an entry copies it. Over a run of tens of thousands of reports, copying every incident on every commit would make the core task, which applies entries, the bottleneck. Pruning uses log position and committed timestamps, never a local clock, so every node prunes identically.

## DL-059. A prioritized responder list makes the cost knob real

- Date: 2026-11-01. Status: agreed (integration review, 2026-11-02). Adds `Plan::responders`.
- Problem: measured on its own, the assignment step took 0.23 ms at `top_k` 100. Most incident–resource pairs are incompatible, so the Hungarian algorithm finishes far below its worst case. At that cost the nodes are network-bound and load balancing has nothing to balance.
- Decision: each plan also computes the **prioritized responder list** the project description gives as an example output (p. 3). For up to `top_k` capable responders, the assignment is solved again with the new incident forced onto that responder, and responders are ranked by the total cost. The list is the substitutes to send if the assigned responder cannot go.
- Measured (release build, 300 resources, 400 waiting incidents):

| `top_k` | ms per plan |
|---|---|
| 10 | 0.10 |
| 25 | 0.46 |
| 50 | 1.89 |
| 100 | 9.57 |
| 200 | 52.6 |

  Doubling `top_k` costs about 5×, so service time can be set predictably from the configuration.
- Alternatives: a busy-loop or repeated identical solves. Rejected: CPU spent on nothing the client receives is a sleep in disguise and would be hard to defend in the report.
- Evidence: `service_time_against_top_k` (ignored by default; run with `--release -- --ignored --nocapture`).
- Amended 2026-11-02 (DL-071): the list is still ranked over up to `top_k` candidates, so the cost knob is unchanged, but a plan keeps only the best 10. One hundred substitutes made every log entry about 1.2 KB (2.5–3 KB in memory) and bloated replication, catch-up and memory on all three nodes; ten are more than a dispatcher would use.

## DL-060. The planning worker pool

- Date: 2026-11-01. Status: agreed (integration review, 2026-11-02). Implements DL-017 and the `PlanPool` rules of DL-052.
- Decision:
  - `node::WorkerPool`: `planner.worker_threads` OS threads (default cores − 1), one shared queue under a mutex and condition variable. Results go back through a callback, which the runtime forwards to `NodeTask::on_planned`.
  - `submit` never refuses. `is_full` is true when queued plus running jobs reach `planner.queue_capacity`, the admission limit the core task checks before selection.
  - A job past `timeouts.max_replans` is answered `Refused` without planning, so the request commits and its retries are answered.
  - **Load sample**: queue length counts queued and running jobs; service time is a moving average with weight 1/8 on the newest plan; CPU is this whole process's share of the machine, from `sysinfo`, re-measured at most once per `sysinfo`'s minimum interval. Measuring the whole process means the load knob's burner threads raise the score, which the load-imbalance demo relies on.
- Evidence: five unit tests in `workers.rs` (every job planned once past the limit, re-plan cap, cancellation, service-time average, clean shutdown).

## DL-061. An executor answers from the committed entry, not its own copy

- Date: 2026-11-01. Status: agreed (integration review, 2026-11-02). Changes `node::task`; Abdallah to review.
- Problem found: with the real planner in the three-node chaos simulator, seed 5 answered a client with a plan different from the committed one. Sequence: a retransmitted `PROPOSE` drew two `Stale` replies; the executor re-planned on the first and that plan committed; the second, late `Stale` was taken as the answer to the new plan, so the executor re-planned again and overwrote its copy; the coordinator then reported `Committed` (it matches by executor) and the executor answered from the overwritten copy. The fake planner rarely produced `Stale`, so this had not appeared.
- Decision: on `Committed(seq)` the executor answers with the result in the committed entry. If the entry is not yet applied locally, it answers when that entry is applied.
- Alternatives: tag each proposal with an attempt number so late replies can be discarded. Rejected for now: it changes the wire protocol for a race that answering from the log already makes harmless.
- Evidence: `the_real_planner_keeps_assignments_consistent_under_faults` (node) passes 40 seeds, as does the existing chaos test; before the fix, seed 5 failed.

## DL-062. Waiting incidents are dispatched when capacity appears; updates never free assigned units

- Date: 2026-11-02. Status: agreed (integration review of workstream D). Changes DL-057 and the update semantics of DL-056.
- Problems found:
  - `UpdateResource` set `available` directly, ignoring units already assigned. A 3-unit vehicle assigned in full, then updated to 3, was handed out a second time: 6 units from a capacity of 3.
  - Every report plan also reassigned and wrote the waiting incidents it touched. Concurrent reports therefore all wrote the same waiting incidents, and all but one were rejected as stale. In the reviewer's chaos runs up to 46% of requests ended `Refused` after the re-plan cap; the client got an answer, but the report was lost.
- Decisions:
  - A report plan writes only its own new incident and, if it gets one, that incident's resource. The waiting incidents still take part in the solve, so the new incident does not take a responder a more urgent one should have.
  - Waiting incidents are dispatched by the plan that makes capacity appear: a new offer, or an update. That plan gives the resource's free units to the most urgent capable waiting incidents, at most `top_k` of them, and writes only that resource and those incidents.
  - `UpdateResource { available }` sets how many units the owner offers in total, assigned ones included. Capacity never drops below the assigned units, so `capacity == assigned + available` always holds and a unit can never be given out twice.
- Evidence:
  - New planner tests: an update after a full assignment hands out nothing more; an update that frees units dispatches a waiting incident; an offer dispatches waiting incidents, most urgent first; a report writes only its own incident and resource.
  - The real-planner chaos test now sends resource updates, and its audit of `assigned + available == capacity` covers them.
  - Give-ups after the re-plan cap fell from up to 46% to under 1% on 15 of 16 seeds (DL-063).

## DL-063. Re-plan only after catching up; known limit under overload

- Date: 2026-11-02. Status: agreed. Refines DL-052.
- Decision: after a `Stale` rejection the executor waits until it has applied the log up to the coordinator's position at the rejection, at most 500 ms, before planning again. Planning at once read the same old snapshot and was rejected again. A late duplicate `Stale` for a send already re-planned is ignored.
- Also:
  - The state machine copies its snapshot only for entries that write something, so view, no-op and injection entries never force a copy while planning jobs hold the snapshot.
  - A planner panic becomes a `Refused` result instead of killing a worker and stranding a claimed request.
  - `PROTOCOL_VERSION` is now 2, because `Plan` gained `responders`.
- Known limit: a job plans from the snapshot taken when it was queued. Under overload, with long queues and one planning thread at 200 requests/s, about 7% of requests still give up after the re-plan cap; on every other measured seed it is under 1%. The fix is to take the snapshot when a job starts. That changes the pool interface shared by workstreams B and D, so it is deferred past the 2 November code freeze.

## DL-064. Runtime fixes from the integration review

- Date: 2026-11-02. Status: agreed (integration review of workstream B).
- **No false suspicion on waking.** The heartbeat thread re-read the silence flag in its detection step, after a receive wait of up to 5 ms. The silence usually ended during that wait, so the detectors ran before being restarted, against heartbeats from before the silence. The woken node suspected both peers after every injection (3 of 3 in the reviewer's probe). That inflated the false-suspicion count and delayed its `Join`. The detection step now uses the value read at the top of the loop. A regression test checks that the victim logs no `suspect` after `inject_end`; it fails on the previous code.
- **Client connections are closed on every writer exit.** After a write error or the 5 s write timeout, the writer returned without shutting the socket. The node kept executing that client's requests but never answered them. Both directions are now shut down on every exit, so the client reconnects.
- **Test timing.** The localhost end-to-end test asserted more than 10 heartbeats after a run that takes about 0.2 s on a fast machine; it now waits for them.
- Follow-ups recorded, not done before the code freeze (all but retiring old peer incarnations were done in DL-067 and DL-073):
  - a bounded client input channel;
  - retiring old peer incarnations in the link;
  - logging version and decode errors in `resource_sample`;
  - `rm-ctl` reporting `ok` only when an injection actually starts;
  - logging `reply` only when it was sent;
  - resolving peer addresses at start;
  - a failing exit code after a core panic;
  - tests for `rm-ctl`.

## DL-065. Integration of workstreams B and D in `rm-node`

- Date: 2026-11-02. Status: agreed. Owner: Abdallah (integration).
- Decisions:
  - `rm-node` runs workstream D's state machine (`incident::State`), planner (`IncidentPlanner`) and worker pool (`WorkerPool`) on workstream B's runtime. Finished plans reach the core task through B's `PlanSink`. B's placeholder pool is kept for stress tests only, behind `--dev-spin-us`; the startup line names the planner in use.
  - The pool reports each plan's service time with the result. The core task logs it as `plan_end` (`service_us`, `read_set_len`), which the analysis needs for per-node busy time and Jain's index.
  - `inject_end` carries the injection number `k`, as the event schema says; the analysis matches it to its `inject_start` and no longer fails when `k` is missing.
  - The pool never starts with 0 planning threads, which would strand every claimed request on a one-core machine.
- First end-to-end run on one machine (3 nodes, real load generator, 300 requests/s open loop, coordinator silenced for 5 s): 9,002 requests, none lost. p50 4 ms, p99 49 ms. The silenced coordinator was removed from the view after 0.37 s and back in it 0.09 s after waking. Jain's index over busy time 0.986. All three nodes ended with identical logs.
- Open: the failover-time metric read 1.0 s and 6.5 s in two runs of the same scenario, while the other failure measures barely moved; its in-band threshold needs checking against real baselines before the experiments are reported.

---

Entries DL-066 to DL-070 record the fixes from the pre-deployment review of 2026-11-02: four reviewers checked the merged code against the Phase 1 requirements, and one end-to-end run on one machine (3 nodes, 3 load generators, 450 requests/s, periodic injection plus an operator silence of the coordinator) measured the effects. "Before" and "after" below are that same run (`e2e1`, `e2e2`), same seed and configuration. Owner: Abdallah (integration).

## DL-066. Replication to a silent peer: probes, not repeated batches; status, lease and injection fixes

- Date: 2026-11-02. Status: agreed. Changes `replication::core`; refines DL-030, DL-031 and DL-034.
- Problems found:
  - **Append flood.** Every commit flush (10 ms) reset `sent_up_to` to `matched` and resent from there, so a peer that acknowledged nothing got the same batch of up to 256 entries a hundred times a second, and the link kept every copy for retransmission. In the simulator a 5 s silence at 100 requests/s sent 27,909 entries for about 500 committed. In the real run the coordinator sent 66 MB in 8 s to a silenced node and its memory grew to 235 MB without coming back.
  - **Stuck in SYNCING.** A node waking from a short silence learned its catch-up target from the first `Append` but rechecked its status only when the commit position moved. On an idle cluster it never moved, so the node stayed SYNCING, claimed nothing, and its `active` event (the recovery-time measurement) was missing.
  - **Lease measured in the wrong place.** The lease counted acknowledgments when the core task processed them. Under overload they wait in its input queue, and a coordinator could step down with nothing wrong, pausing commits for more than a second.
  - **Injection precondition.** "All three ACTIVE" was approximated by "three in the view, none suspected", which a node that had just woken and not yet caught up satisfied.
- Decisions:
  - A peer is **responsive** if it acknowledged an `Append` within two heartbeat intervals. Responsive peers get new entries as they are appended, and on the heartbeat or commit flush only what was never sent; the link delivers what is in flight, and a loss shows up as a failed log-matching check, whose refusal repairs it. An unresponsive peer gets nothing but an empty probe each heartbeat interval; its first acknowledgment restarts the catch-up, one batch per round trip.
  - A follower rechecks its status after every `Append`.
  - The runtime tells the core when the transport last accepted anything from each peer (`Core::heard_from`); the lease counts that as well as processed acknowledgments. Safety still rests on epochs (DL-031); the lease only decides when a cut-off coordinator stops trying.
  - Scheduled and operator injections are refused while a peer is not responsive.
- Evidence:
  - New simulator tests: a silenced follower now gets 18 entries while 497 are committed (it was about 28,000); an idle node becomes ACTIVE after a short silence; a coordinator whose peers are heard keeps its lease, and steps down as before when they are not.
  - Real run after the fix: while node 3 was silent for 8 s the coordinator sent its normal 0.2 MB/s; the 14.5 MB when node 3 woke is the 3,600 entries it had missed, sent once. Coordinator memory ended at 120 MB instead of 235 MB.

## DL-067. Operator and runtime additions for the six-machine runs

- Date: 2026-11-02. Status: agreed. Changes `node::{runtime, net, link, main}`, `rm-ctl`, `proto::config`, `loadgen::sampler`.
- Decisions:
  - **Load knob** for the load-imbalance demo: `rm-ctl load <node> --threads N [--duty P] [--duration-ms D]` starts `selection::knob::CpuBurner` threads inside that node's process (operator line `load <threads> <permille> <ms>`), `--threads 0` stops it, and a duration stops it by itself. It has to run inside the node: the score's CPU term is this process's share of the machine (DL-060), so an outside CPU hog would not move it. Each change is logged as `load_knob` (`threads`, `duty_permille`, `duration_ms`, `on`). Before this the burner existed but nothing could start it.
  - **Clean stop.** `rm-node` flushes its event log and exits 0 on SIGTERM or SIGINT (a one-thread tokio runtime waits for the signals; the workspace forbids `unsafe`), and exits non-zero if the core thread panicked. Before, the runner's SIGINT was ignored and the following SIGTERM lost up to 0.5 s of events.
  - **Bounded client input.** At most `CLIENT_BACKLOG` = 4,096 client requests wait for the core task; more are dropped unread and counted (`client_overload_dropped`). The client sent the same request to the other two nodes and retries, so an overloaded node simply takes no part, as when its planning queue is full (DL-052).
  - **Measurements.** Each node `resource_sample` adds new peer messages sent by protocol role (`msgs_tx_election`, `msgs_tx_replication`, `msgs_tx_claim`, `msgs_tx_commit`, `msgs_tx_other`) for the election-overhead measurement; `core_lag_ms_max`, how late the core loop ran, as an overload signal; `events_dropped`; `client_backlog`, `client_overload_dropped`, `decode_errors`, `version_errors`; the round trip and missed-heartbeat share per peer (DL-069); the claim timeout in use; and the load knob. `reply` is logged only when the reply was actually queued for sending. `rm-ctl status` adds `plans`, `claims`, `queue_len`, `cpu_permille`, `load_knob` and `incarnation`, which the live demo reads.
  - **Operator answers.** A coordinator that declines an injection answers `error: injection refused: <reason>` instead of `ok`.
  - **Addresses.** `cluster.nodes[].host` must be an IPv4 address. Sockets bind IPv4, and the heartbeat thread sends to the first address a name resolves to; a name that resolved to IPv6 first (common for macOS `.local` names) would have lost every heartbeat silently.
  - **Clocks.** `clock_offset` falls back to systemd-timesyncd (`timedatectl timesync-status`, the Ubuntu default) when chrony is absent; `source` says which was used.
  - Smaller: the acceptor sleeps 10 ms after an `accept` error instead of spinning (for example out of file descriptors); the link hands delivered bodies on instead of deep-copying them; the stale "placeholder until D is merged" notes are gone.
- Evidence: localhost test `the_load_knob_raises_one_nodes_cpu_and_stops_on_time` (operator command, status fields, expiry, refusals); a 50 s run with the knob on node 2 for 20 s from second 15: plans per 5 s were about 740 on every node before, 0 on node 2 and about 1,080 on nodes 1 and 3 during, and back to about 740 each after; SIGTERM stopped all three nodes with complete logs. Parser tests for timesyncd output; config test for host names.

## DL-068. A planning job reads the newest snapshot when it starts

- Date: 2026-11-02. Status: agreed. Changes `PlanJob` (`node::task`), `WorkerPool`, `DevPool`. Resolves the known limit in DL-063.
- Problem: a job held the snapshot current when it was queued. Under overload each queued job could pin a different version of the state, up to `queue_capacity` (256) full copies, and a job planned from state that could be seconds old, which is why about 7% of requests gave up after the re-plan cap in DL-063's overload run.
- Decision: the core task publishes the newest snapshot in a shared `SnapshotSlot` after each batch of applied entries; a job carries the slot, and the planning thread reads it when it starts the job. The state still copies its snapshot on a write only while a planning thread holds the old one, as before.
- Effect: at most one snapshot per planning thread plus the current one stays alive, and every plan reads the freshest committed state. Re-plans in the real run fell from 3.5% to 2.4% of requests.
- Evidence: `a_job_reads_the_snapshot_current_when_it_starts_not_when_queued` (a job queued behind a blocked one sees the snapshot published after it was queued).

## DL-069. A node ranks itself from the heartbeat it actually sent; node round trips from heartbeat echoes

- Date: 2026-11-02. Status: agreed. Changes `node::{heartbeat, task, runtime}`, `selection::Selector`, `proto::Heartbeat` (`PROTOCOL_VERSION` 3). Refines DL-024 and DL-038.
- Problem: 25.7% of requests got two competing claims, 1.33 claims per request, and about 37% of requests waited one or two claim timeouts (20–40 ms) before anyone claimed, while planning took about 0.5 ms. In the logs, the typical case was two nodes each ranking the other first and both waiting.
- Cause: a node reset its own local correction (claims since its last heartbeat, Section 5.1) when its core task refreshed the heartbeat content, but the heartbeat thread sends on its own 100 ms schedule, so the datagram left up to an interval later, and peers reset their count of its claims only when it arrived. For most of each interval the node and its peers counted its claims from different starting points. A claim is worth about 4 score points against a quantum of 50, so with a dozen claims in the gap, one view in four crossed a step the other did not.
- Decisions:
  - The heartbeat thread hands each heartbeat back to the core task once sent (`Input::HeartbeatSent`); the node starts ranking itself from that load then, as its peers do on receipt.
  - **Round trips.** Each heartbeat echoes, per peer, the last heartbeat number received from it and how long it was held; the peer computes `now − sent − held` on its own clock, NTP-style, and smooths it (1/8). The heartbeat thread is independent of planning load, so this is the network round trip. The claim timeout is now `max(claim_timeout_min_ms, 3 × RTT)` as DL-024 intended; nothing called `set_peer_rtt_ms` before, so it was always the minimum. On localhost the round trip is 0.1–0.3 ms; on a congested network it raises the timeout instead of causing spurious claims.
  - **Missed heartbeats.** Each node now measures every peer's missed-heartbeat share (a moving average over about 32 heartbeats, from gaps in their numbers) and feeds it to the score's reliability term. Its weight stays 0 by default for the reason in DL-047; it is logged per peer so the report can show it.
- Alternatives: counting only claims for requests seen at least one claim timeout ago, on every node. It also makes the views agree, but delays the correction by a claim timeout and herds every request in that window onto one node. Not needed once the heartbeat cause was removed.
- Evidence, same run before and after: competing claims 25.7% → 0.46% of requests; claims per request 1.33 → 1.00; duplicate results suppressed by the coordinator 214 → 2; latency mean 18.9 → 6.8 ms, p50 5.2 → 3.1 ms, p95 46 → 10.5 ms, p99 55 → 27 ms; requests lost 0 in both. Load shares and Jain's index unchanged (0.968, 0.969).

## DL-070. Score inputs and defaults

- Date: 2026-11-02. Status: agreed. Changes `proto::config` defaults, `node::workers`, `node::task`. Refines DL-024 and DL-060.
- Decisions:
  - `score.service_cap_ms` 500 → 50. Plans take 3–20 ms at the default cost knob, so with a 500 ms cap the service-time term was at most 10 points of the score, less than one quantization step, and the term the protocol describes did nothing.
  - The service-time average decays by 1/8 per load sample once a node has had nothing to plan for 1 s. Otherwise a node slowed once, for example by the load knob, kept its old average while idle and might never be ranked first again to measure a new one.
  - **CPU** is measured as the process's accumulated CPU time over our own wall-clock window of at least 250 ms, not `sysinfo`'s `cpu_usage`. On Apple Silicon that divides by a wrong interval when refreshed under 200 ms apart, and about one reading in thirty came out near zero (seen in the review: 98‰ read as 5‰). The placeholder pool measures CPU the same way, so the load knob works with it too.
  - `config/cluster.example.toml` turns on periodic injection (`[inject] enabled = true`, a random 1–20 s silence every 45–75 s), which the project description requires of the servers themselves. Sweeps set it explicitly.
  - `policy.ranker = "mwbe_bids"` is refused at start-up. The fresh-bid round was the first item on the plan's cut list and was never built, so that setting ran exactly `mwbe_cached` under another name; a comparison between the two would have measured nothing.
  - An executor told `NotInView` keeps the request and plans it again after the usual wait instead of dropping it. If the view change that caused the refusal applies, the selector aborts the request first, as before; if it was uncommitted and a new coordinator discarded it, the node is still in the view and still holds the claim, and dropping the request would have stranded it until the client gave up.
- Evidence: `the_service_time_average_decays_while_idle`, `cpu_use_of_a_busy_thread_is_measured`, the localhost knob test; all simulator and chaos tests unchanged.

## DL-071. The planner's matrix columns are bounded, and the answer is checked

- Date: 2026-11-02. Status: agreed (pre-deployment review). Owner: Youssef; Abdallah reviewed. Refines DL-020, DL-056, DL-059.
- Problem: `top_k` bounded the rows of the assignment problem but not its columns. Every available resource able to serve any row became a column, and the matrix was solved up to `top_k + 1` times. Resources live for their lease plus 60 s, so during a stress run plans grew from 19 ms (300 resources) to 946 ms (30,000), and latency drifted upwards for reasons unrelated to load balancing.
- Decision:
  - Each waiting incident brings its `COLUMNS_PER_ROW` = 3 cheapest capable resources, and the new incident its `top_k` cheapest, which are also the responder candidates. They are found by walking resources grouped by kind, zone and free units, nearest zone first, never by scanning everything per row.
  - The solver returns the dual prices of the rows. If any row's price exceeds the cost of its c-th cheapest column, other rows took all of its cheap columns; that row's columns double and the problem is solved again. The forced solves that rank responders are checked the same way. The answer is therefore exactly the optimum of the unrestricted problem, not an approximation.
  - A plan keeps the best 10 responders (DL-059, amended): a report entry went from 1,152 to 257 bytes on the wire.
  - Rows and dispatch candidates are chosen with a partial selection instead of sorting every open incident.
- Alternatives: every resource a column (time grows with the resource count); a fixed c without the check (silently suboptimal under contention, which tied costs make common); a spatial index inside `Snapshot` (changes the shared API).
- Measured scaling: about k² when waiting incidents do not compete for resources, about k³ or steeper when they do. DL-020's "roughly cubic" holds only under contention.
- Evidence (release build, `top_k` 100):

| Resources / open incidents | Before | After |
|---|---|---|
| 300 / 300 | 18.9 ms | 15.5 ms |
| 3,000 / 2,000 | 82.1 ms | 12.1 ms |
| 10,000 / 5,000 | 322 ms | 13.0 ms |
| 30,000 / 10,000 | 946 ms | 13.7 ms |

  `bounding_the_columns_changes_no_total_cost` compares totals with the unbounded solve on 400 random campuses at c = 1, 2 and 3, and fails if the dual check is disabled. `service_time_against_resource_count` and `service_time_against_top_k` are the benches (ignored by default).

## DL-072. Assignments hold units until they expire; time-dependent state is read, not applied

- Date: 2026-11-02. Status: agreed (pre-deployment review). Owner: Youssef; Abdallah reviewed. Changes `ResourceOffer` (`PROTOCOL_VERSION` 3), DL-058, DL-062.
- Problem:
  - Units given to an incident never came back when the assignment expired, so over a long run every resource drained to zero.
  - `IncidentStatus::Expired` was never produced: a query for an incident past its TTL still said Open.
  - The full incident and assignment maps were never pruned, and a zone query scanned every incident on the core thread.
- Decision:
  - `ResourceOffer.holds` lists each assignment's units and expiry, with `capacity == available + Σ holds` always. A resource's free units at time t are its available units plus those of holds expired by t. Every plan that writes a resource first moves its expired holds back into `available`. Apply never moves units by itself.
  - A report whose solve gives a waiting incident a resource dispatches it as an offer would, each incident served once and version-checked, so returned units do not sit idle while a waiting incident claims them in every solve.
  - `UpdateResource` counts expired holds as free and keeps capacity at or above the units still held (DL-062).
  - Queries answer as of the request's `sent_at_ms`: `Expired` for an incident past its TTL, effective availability for a resource, a zone index for zone queries. Once pruned, an item is unknown.
  - Pruning, at the same log positions as before, also removes incidents, assignments and index entries, and copies the snapshot only if something goes.
  - **Pruning clock:** the median client timestamp of the last 31 committed entries that carry one (`CLOCK_WINDOW`), instead of the latest. Deterministic as before, and one client with a fast clock can no longer make every node prune live data.
- Alternatives: releasing units at apply or prune time. Rejected: the coordinator checks only the objects a plan writes, so a concurrent stale plan could overwrite the released units unnoticed, breaking I3. Deriving holds from assignment records was rejected because the snapshot has no per-resource index and the resource's version would not cover them.
- Reason: availability stays a pure function of committed writes and the reader's timestamp, and every change to it is version-checked like any other write.
- Evidence: tests for holds returning units, returned units going to the most urgent waiting incident, released units being version-checked, updates, a long run that never over-allocates and keeps reusing units, `Expired` on query, pruning of snapshot, state and index, the zone index against a scan, and `one_client_with_a_fast_clock_cannot_make_the_nodes_prune_live_data`. The real-planner chaos test now keeps its own ledger of assignments and checks that `available + Σ holds == capacity`, that every hold is a committed assignment held once, and that no hold is released early; it fails if a report's resource is dropped from its read set.
- Known limit: the snapshot is a set of `BTreeMap`s, so a committed write copies it whenever a planning thread holds the old one, about 0.77 ms at 30,000 resources and 10,000 open incidents. Sixty-second runs stay far below that size. A persistent map would remove the copy but changes the shared `proto` API, so it is left for Phase 2.
- Amended 2026-11-02 after a second review (Youssef; Abdallah reviewed):
  - **Dispatch keeps the matching.** A resource the solve gives to a waiting incident is dispatched to that incident first, and any units left go to the most urgent capable ones. Handing it to the most urgent instead could leave waiting an incident that only that resource can serve, while another resource sat idle.
  - **Returned units reach every waiting incident.** Rows are chosen among incidents some free resource can serve. A report also dispatches up to `top_k` resources with units back from expired holds when a capable incident waits outside the rows, which also covers `top_k` 1.
  - **One client's clock no longer decides expiry.** `Snapshot.clients_now_ms` carries the committed clock, the median above. Plans judge hold release, TTL and leases by the request's timestamp clamped to within 5 s of it (`CLOCK_SLACK_MS`). A client a minute fast could otherwise take a unit still held; the version check accepts that plan, because nothing it read had changed. The window is 31 entries rather than 255 because the median lags real time by half the window's span (13 s at 10 requests/s with 255), which would have returned held units late; at low load they can still come back up to the lag, less 5 s, late.
  - **Pruned items stay pruned.** `apply` ignores writes of anything that expired by the last prune's cut, so a plan computed before a prune and committed after it cannot bring an incident or resource back.
  - Evidence: six regression tests ported from the reviewer's reproductions fail before the change and pass after it; `bounding_the_columns_serves_the_same_incidents_under_contention` fails with the dual check disabled; benchmarks unchanged.

## DL-073. Corrections from the second review of DL-066 to DL-070

- Date: 2026-11-02. Status: agreed. Owner: Abdallah. Three independent reviewers re-read the fixes above; these are what they found in the runtime, with the corrections.
- **Probe position (DL-066).** The probe to a silent peer was placed at `matched`. A new coordinator starts with `matched = 0`, so its probe to the silenced old coordinator always matched at 0, and on waking the old coordinator was sent the whole log: in the simulator about 2,160 entries for 180 missed. The probe now sits at `next − 1`, where the peer's log is believed to end, and a refusal's hint moves it back if that is wrong. Now 202 entries for 182 missed (`a_woken_old_coordinator_is_sent_only_what_it_missed`, which fails on the first version).
- **Stale catch-up target (DL-066).** The first `Append` after waking may be a link retransmission from before the silence, carrying a commit position the node already applied; with the status check after every `Append`, the node could become ACTIVE at once although newer entries were committed. For two heartbeat intervals after waking the node now stays SYNCING and raises its target to the highest commit position any `Append` carries; at least one of them was sent after the wake. Recovery takes up to 0.2 s longer as a result. `a_retransmitted_append_from_before_a_silence_does_not_end_the_catch_up` delivers such a stale `Append` and fails without the window.
- **Snapshot slot (DL-068).** The slot held a strong reference to the current snapshot, so the state copied its whole snapshot at the first write of every batch even with no planning thread holding it. It now holds a weak reference; a planning thread upgrades it, and in the moment while the core moves a snapshot nobody holds, waits for the core to republish at the end of the batch. Copies happen again only while a plan actually holds the old snapshot. `StateMachine::snapshot` must therefore return a clone of the `Arc` the state keeps, which every implementation does.
- **Missed heartbeats (DL-069).** The average was kept in thousandths, where `m −= m / 32` stops at 31, so one lost heartbeat counted for ever; it is now kept in millionths and decays to 0. A node waking from its own silence no longer charges its peers for the heartbeats it dropped. `missed_heartbeats_are_not_charged_for_a_nodes_own_silence_and_decay_to_zero`.
- **NotInView (DL-070).** If the view change that removed this node applied while its proposal was out, the selector's abort was ignored and the request was planned again every 500 ms for as long as the node stayed out of the view. A `NotInView` now drops the request when this node's applied view no longer contains it, and plans again only when it does.
- **Smaller:** the first `core_lag_ms_max` sample no longer counts start-up; `rm-ctl silence` asks the coordinator first, so a refusal is reported instead of being hidden behind a follower's "ok", and tries the other nodes when the answer is only "no coordinator".

## DL-074. Third review: the injection margin survives a coordinator change; smaller fixes

- Date: 2026-11-02. Status: agreed. Owner: Abdallah. Five reviewers checked the merged work against the project description and the Phase 1 plan. The correctness reviewer ran the full suite three times (no flakiness), the socket tests ten times, about 5,500 simulator seeds and thirteen targeted scenarios. It found no safety violation: I1–I5 held, every request got one consistent answer, and rejoined nodes always had identical logs and state. Catch-up cost 1.1 entries sent per entry missed. It did find one gap in the plan's criterion A, "the rejoining node always reaches ACTIVE".
- **Injection margin across coordinator changes.**
  - The single-failure precondition required the previous injection to have ended `inject_margin_ms` (5 s) ago, but kept only as the coordinator's own "busy until" time. A new coordinator starts that at its election, so after the coordinator itself was silenced, the woken node could be silenced again about 30 ms after waking, before it was ever ACTIVE.
  - In the reviewer's sweeps this happened in 362 of 7,291 injections. The shipped schedules (an interval at least 20 s longer than the longest silence) cannot hit it, but `rm-ctl silence` could.
  - The coordinator now keeps, per peer, since when it has acknowledged without a gap. An injection is refused until every peer has been continuously responsive for the margin and has acknowledged the latest view entry, so a rejoining node is ACTIVE first.
  - Tests: `a_new_coordinator_keeps_the_injection_margin_for_a_woken_node` and `no_injection_while_a_reconnected_node_is_still_catching_up`; both fail without the change.
- **Every applied view reaches the selector.** The core task passed the selector only the last view of a batch of applied entries. A node that left and rejoined within one batch then counted as a continuous member, so its claims from before it left stayed valid (DL-046). The result could only be a duplicate execution, which I1 suppresses, but it is now exact.
- **Load generator stops on SIGTERM** as well as Ctrl-C, draining and writing its summary, as `rm-node` does (DL-067). The runner and the demo stop processes with SIGTERM.
- **`rm-ctl status` lists the peers each node suspects**, so readiness checks can tell a stable cluster from one that only looks ready between flaps (for example when UDP is blocked).
- Known and accepted: `Selector::tick` scans the request table each tick. Rows are dropped by the clients' `ackedUpTo`, which bounds the table in production; the simulators do not send it, so very long simulations slow down.

## DL-075. Overload: bounded, visible and recoverable; claim-timeout floor; workload TTL

- Date: 2026-11-02. Status: agreed. Owner: Abdallah. From the live performance review: 3 nodes on one 18-core machine, open-loop sweeps to 4,800 requests/s, closed loop, all six policies, the load knob, 20 s silences, automatic injection and a 9-minute soak. Normal operation met expectations: baseline p99 13 ms, detection 224–305 ms, recovery about 200 ms, no flood from a silent node, clean shutdown. Three problems appeared at the edges.
- **Collapse past saturation.**
  - Past about 3,600 requests/s the cluster did not degrade; it collapsed and stayed wedged after the load stopped. `rm-ctl status` timed out on every node, coordinator memory reached 0.95 GB, and a third of requests were never answered.
  - Causes:
    - executors resent every unanswered proposal every 200 ms with no backoff, although the link already delivers it to a coordinator that stays in place;
    - the coordinator added a new waiter for each resend of a proposal still waiting for its commit, so each resend also multiplied the replies;
    - client requests over the core's queue limit were dropped silently, so clients learned nothing until they timed out.
  - Changes:
    - Proposal resends back off, from `propose_retry_ms` doubling to 16 times it, and go at once to a new coordinator.
    - A resent proposal adds no second waiter.
    - The client queue limit is 1,024 (about a tenth of a second of the core's work), and a request over it is answered `Busy` at once.
    - Clients now resend early only when all three nodes answered `Busy`; one busy node takes no part while the others serve the request.
    - The analysis counts requests that never got a final reply (`unresolved`) and warns about overload signals (Busy, refused requests, a full queue), since core-loop lag stayed low during the collapse.
  - Evidence, the same offered load of 4,800 requests/s for 40 s:
    - Before: no recovery.
    - After: about 3,600 requests/s served and every request resolved (answered, or given up after the client's retries). The queue held at its 1,024 limit, with `Busy` answered at once. Peak node memory was 290 MB. After the load, all three nodes answered at once, ACTIVE at the same commit and applied position.
- **MWBE's tail.**
  - At 1,200 requests/s, MWBE's p99 was 22 ms against 7–9 ms for the hash, random and round-robin baselines; the medians were equal. In about 1% of requests the nodes still disagreed on the first-ranked node (a claim in flight while the next request is ranked), and the others waited out the 20 ms claim timeout.
  - The floor of the claim timeout is now 5 ms. It is still three times the measured node round trip when that is larger (DL-069), so it grows on a slower network.
  - Same run, before and after: p99 21.8 → 8.6 ms (hash 7.4 ms); competing claims 0.49% → 0.59%.
- **Drift over long runs.**
  - At a constant 600 requests/s over 9 minutes, plan time rose from 59 µs to 1 ms, node CPU from 11% to 46% and p50 latency from 2.7 to 6.9 ms.
  - Cause: the workload's incidents lived 10 minutes while offers lived 5. Units given to an incident came back only after 10 minutes, so unserved incidents piled up (about 240,000), and every plan and every snapshot copy grew with them.
  - The load generator's incident TTL is now 2 minutes, shorter than the resource lease, so held units return while their resource is still offered, and the backlog of waiting incidents is bounded by two minutes of unserved demand. Sweeps restart the nodes for each run, so their 60-second windows were barely affected.
  - Evidence (5-minute soak at 600 requests/s after the change): p99 latency held at 11.6–12.8 ms every minute (it had climbed from 11 to 24–30 ms), and p50 went from 3.3 to 4.8 ms.
  - Known limit: plan time still grows with the number of live resources, from 0.15 ms to about 1 ms over 5 minutes at 36,000 resources, because each plan regroups every live resource by kind and zone. It levels off once offers start expiring (lease 300 s plus 60 s of slack); node memory and CPU level off with it. Sixty-second sweep runs restart the nodes and never get there.
  - Phase 2 fix: keep that grouping inside the snapshot, updated as resources are written, instead of rebuilding it for every plan.

## DL-076. Sweeps and the demo without ssh: a shared timetable

- Date: 2026-11-03. Status: agreed. Owner: Abdallah.
- Problem: the university lab's six machines (Ubuntu 24.04, wired, one subnet, about 3 ms round trip) have no ssh server, and a university account has no sudo, so none can be installed. `run_sweep.py` and the ssh mode of `demo.sh` start every program over ssh, so neither can run there.
- Decision:
  - `experiments/lab_run.py` computes a timetable from the sweep files, the lab config and an agreed start time. Every machine gets the same timetable, checked by a printed id. Each machine runs its own role's part by itself:
    - the cloud roles start and stop `rm-node` in each slot;
    - the client roles start `rm-loadgen` with the slot's shared start time;
    - client1 also checks that the cluster is ready and sends the run's scheduled silences and load-knob changes with `rm-ctl`.
  - Nothing travels between the machines but the cluster's own traffic. The machines' synchronized clocks (systemd-timesyncd) keep them in step, as `--start-at-ms` already did for the load generators.
  - `pack` bundles each machine's logs. `collect` merges the six bundles into run folders with the same `meta.json` as `run_sweep.py`, so the analysis is unchanged. A run with missing logs, a cluster that was not ready, or a failed scheduled action goes to `_failed`.
  - The lab config (`config/lab.toml`) is kept in git, so all six machines get the same file with `git pull`.
  - `lab_run.py check` reports, per machine:
    - its role, commit and clock synchronization;
    - whether its binaries are older than their own sources (cargo's dep-info);
    - whether a cloud role's address matches the config.
  - For the demo, `lab_run.py demo` starts each machine's part, and `demo.sh --attach` watches the cluster and drives the scenarios with `rm-ctl` only.
  - Alongside: the load generator's frontend now passes SIGTERM on to its worker processes; a stop signal used to reach only the frontend, so workers with no end time ran on.
- Alternatives:
  - an ssh server run as the user: it isn't installed, and unpacking it from Ubuntu's package is fragile;
  - asking the lab to install one: requested, but not in time;
  - starting each run by hand on six machines: hundreds of coordinated starts for the full sweeps.
- Limits:
  - A slot's timing is fixed, not adaptive: a run that needs longer than its slot is cut at the slot's end.
  - A machine that misses its start skips the runs already begun, and `collect` reports them as missing.
- Evidence: all six roles run as separate processes on one machine with the smoke sweep, then pack, collect and analyse: the silences, the load knob and the recovery were all measured, as with `run_sweep.py`. `demo.sh --attach` ran scenarios 1–4 against hand-started roles. `experiments/test_lab_run.py` covers the timetable's determinism and non-overlap, placeholder addresses, and collection (including a run parked because its cluster was not ready).

## DL-077. Measurements in an emulated lab; claims logged after re-admission; no reads while catching up

- Date: 2026-11-04. Status: agreed. Owner: Abdallah.
- Problem: the lab is not available long enough before the deadline to run the full sweeps there (about 7 hours at 5 seeds).
- Decision: the sweeps run in an emulated lab on one laptop (`experiments/docker/lab.sh`), at commit `be3cf4e`:
  - six containers (Ubuntu 24.04, as in the lab), one per machine role, and a controller, on one private network (172.30.0.0/24, `config/docker.toml`);
  - each machine's container adds 1.65 ± 0.35 ms (normal) to every packet it sends (`tc netem`). The measured round trip between containers is 3.56 ms; the lab's is 3.3 ms;
  - a CPU quota of 3 CPUs per container (`CLOUD_CPUS=3 CLIENT_CPUS=3`, on an 18-core host), so nodes and clients do not take each other's CPU;
  - an ssh server in each container, so `run_sweep.py` and the analysis run unchanged, with `experiments/machines.docker.toml`.
- Limits:
  - The containers share one host's kernel, memory bus and clock. Clock offsets are near zero, smaller than in the lab (timesyncd, a few ms), so the one-way delays measured across machines are more exact here than they would be in the lab.
  - The delay is added on send only, with no loss and no switch queueing; the lab's wired network has neither under this load.
  - The demo and a short confirmation run use the real lab (`lab_run.py`, DL-076).
- Found while analysing the failure sweep, and fixed after it (not in the measured binaries; neither changes a measured number):
  - **Claims logged before `active`.** A node re-admitted to the view claims its held requests in the same step. The view was handed to selection while the batch was being applied, before the core logged `active`, so the claims came a few microseconds before it. The analysis counted them as work before converging. Views now go to selection after the batch, so `active` comes first. For runs measured before this change, the analysis ignores claims in the last 2 ms before `active`. With that, every run shows no work before converging.
  - **Reads while catching up.** A node that was not ACTIVE still answered reads from its applied state, which may be behind. It now leaves them to its peers, which got the same request, as it already did for writes.
  - **Counts that included the runner's own starts and stops.** The analysis counted suspicions, view removals, step-downs and elections over the whole node log. That includes the start-up, when the runner starts the nodes one by one (the first one suspects the others), and the teardown, when it stops them one by one after the load (a coordinator stopped first is suspected, removed and replaced). Every run showed about four false suspicions and one wrongful removal, and an "election after startup" whenever node 1 was the coordinator. These are now counted only while the clients run (`service_span`: first client send to last client event), and an election that starts after it is marked `teardown`. Recount: the failure sweep has no false suspicions or wrongful removals, and its 24 later elections are exactly the runs whose silenced node was the coordinator. The latency sweep has none in 119 of 120 runs.
  - **The one exception is real.** The highest-ID baseline at 1,500 requests/s (seed 5) is far past its capacity: 514,000 Busy replies, and backlogs full 84–90% of the time. Each node's core loop stalled for up to 2–3 s, so heartbeats were late, the peers suspected each other (7 times) and elected once. A timeout-based detector cannot tell a stalled node from a failed one. The other policies' runs at the same load had no false suspicions.

## DL-078. Presence writes take the Phase 1 write path and carry the operation; the directory stays out of the snapshot

- Date: 2026-12-01. Status: proposed (C); reviewed by A, amended by DL-085; for review by B. Phase 2 plan, decisions 1 and 4.
- Decision:
  - Register, refresh, move and deregister are ordinary writes (`Op::Presence`): claimed by MWBE, planned, proposed, committed and applied like any other request. Consistency on the three nodes, duplicate suppression by `reqID` (I1) and recovery after a rejoin come from Phase 1 unchanged.
  - The executor's plan only checks the request (zone, lease bounds, number of capabilities, endpoint length) and wraps it in `Write::Presence`, with the sender's `ClientId`, incarnation, request `seq` and timestamp (`directory::plan_presence`). The read set is empty.
  - The outcome is decided when each node applies the entry, by the rules in `crates/directory/src/table.rs`, in log order. The client is told `Committed`; what the write did shows in later queries and in the `presence_register` event.
  - The directory is held next to the incident state (`directory::PresenceState`), not in the planning snapshot. `incident::State::apply` no longer copies the snapshot for an entry whose writes are all presence writes, so presence refreshes never force the copy DL-072 describes.
  - Wiring: `directory::WithPresence` wraps the incident planner and `PresenceState` wraps `incident::State` in `rm-node` (`crates/node/src/main.rs`); every change goes to the event log through a sink.
- Alternatives:
  - The executor computes the new record and the coordinator checks its version (the incident path, DL-057). Rejected: two refreshes from one user in flight would make one of them stale and retry for nothing, and the planner would need the directory in the snapshot, which decision 4 rules out.
  - Presence as soft state exchanged between nodes. Rejected in the plan: the three tables could differ, and the demo must show they agree.
- Cost: one committed entry per user per refresh interval. With the defaults (30 s lease, refresh every 10 s) 3,000 users make 300 writes/s, the plan's estimate. The discovery sweep measures it; the fallbacks are a longer refresh interval or batching at the coordinator (plan, cut list item 1).
- Evidence: `crates/directory/tests/cases.rs`: the planner checks and routing, presence applied beside incidents without copying the snapshot (`Arc::ptr_eq`), queries reaching the directory and incident queries still reaching the incident state.

## DL-079. Presence time: applied at the client's timestamp, capped; queries at their own time

- Date: 2026-12-01. Status: proposed (C); reviewed by A, amended by DL-085; for review by B. Phase 2 plan, decision 2 (changed).
- Decision:
  - A write is applied at its client timestamp, capped at 5 s past the later of the user's own current expiry and the newest time any other recent writer was applied at (`Directory::time_of`). The record expires at that time plus the lease. Writes are recorded at the capped time, so an inflated timestamp never raises anyone else's cap.
  - A user is offline from `expires_at_ms` on. Queries filter at the query's own timestamp, like incident queries, so the same query gives the same answer on every node that applied the same entries.
  - Records are pruned at fixed log positions (every 1,024 entries) once they expired 60 s before the pruning clock: the second-highest applied time of the last 31 distinct writers. A write stamped before the last prune's cut is ignored, so it cannot bring back a user whose history was pruned.
- Why not the plan's version (the request time clamped to a committed clock, as in DL-072): with a median over recent writes the clock lags by half the window. When few users write (the demo), one user refreshing every 3 s fills a 31-entry window with 90 s of history, and a refresh clamped to that clock gets a shorter lease than it asked for. A median over one value per user does not lag, but a user who stopped refreshing keeps its old value in the window, and with two users it held the other's leases at the departed user's time. Both were found by the tests below before any measurement.
- Limits: a client whose clock runs ahead can stamp each write up to 5 s past its own current expiry, so it can stay online somewhat longer than its lease after it stops refreshing. It gains nothing over refreshing honestly, and no other user's record or answer is affected. When it is the only writer, nothing caps it.
- Evidence: tests for a refresh committed late but sent inside the lease (applied at its send time), a refresh sent after expiry (a new registration), a client a day ahead (capped), a user who stops refreshing not shortening another's lease, offline at exactly `expires_at_ms`, pruning only at multiples of 1,024, and writes before the prune cut ignored.
- Amended 2026-12-03 by DL-085: the clock is the lower median of a sample of the users still writing (each user's latest claimed time, counted at most once per refresh interval), not the second-highest of the last 31; two fast clocks could prune every honest record. The limits above are restated there.

## DL-080. One record per user; a user's operations are ordered by its request sequence

- Date: 2026-12-01. Status: proposed (C); reviewed by A, amended by DL-085; for review by B. Phase 2 plan, decision 3 (refined).
- Decision:
  - The directory key is the user's `ClientId`; a request can only change its sender's record.
  - Each user has a mark: the incarnation, request `seq` and timestamp of the last applied write. It is kept after a deregistration, until pruned.
  - Same run (same incarnation): a write with a `seq` at or below the mark is ignored. A late retry of an older refresh therefore cannot undo a newer move or bring back a user who left.
  - Another run, while the record is live: a registration replaces the record if it was sent at or after the mark's timestamp; any other write from that run, and an older registration, is ignored.
  - Register, refresh and move all carry the full presence info (role, zone, endpoint, capabilities), so a late refresh or a move that arrives after the lease ran out can register the user again with no extra round trip.
  - A repeated `reqID` never reaches the directory twice (I1 at the coordinator).
- Change from the plan: the plan said "a registration from a newer incarnation replaces the old record; one from an older incarnation is refused". Incarnations are drawn at random when a client process starts (`proto/src/ids.rs`), so they have no order. "Newer" is judged by the client's own timestamp instead, which both runs of the same client share.
- Evidence: tests for a late retry after a move, a newer run replacing the record and the old run's refresh, registration and deregistration being ignored, a repeated registration only extending the lease, and a late refresh after a deregistration.
- Amended 2026-12-03 by DL-085: a request from another run sent before the last applied one is ignored even when the record has lapsed.

## DL-081. Discovery queries, indexes and the client side

- Date: 2026-12-01. Status: proposed (C); reviewed by A, amended by DL-085; for review by B and E.
- Decision:
  - Queries (`Query::Presence`): online, in a zone, with a capability, in a zone with a capability, one user, and a digest. They are answered from applied state by any node, in `ClientId` order, at most `presence.max_answer` (500) records. Each answer also gives how many matched and the `seq` it reflects.
  - Indexes, kept in step with the records in the same apply step: zone → users, capability → users, (expiry, user). A zone-and-capability query walks the smaller of the two sets. Counting who is online reads the expiry index.
  - `PresenceQuery::Digest` returns the record count, the online count and an FNV-1a hash of every record, every mark and the pruning clock, for `rm-ctl directory` (A) and the demo's consistency check.
  - Capabilities are `ResourceKind`s (spec p. 4: "advertised capabilities/resources"). Roles are Member, Responder, Volunteer and Operator, for filtering only.
  - Client side (`directory::Agent`, driven by `client::Presence`): register at startup, refresh every `refresh_ms` (10 s) on a 30 s lease, so one refresh can be lost without the user going offline (two in a row take it offline from its expiry until the next attempt; corrected 2026-12-04), register again once a whole lease has passed with no committed refresh, move, leave. Discovery answers are cached for `cache_ms` (1 s), dropping users whose lease ran out since; a move clears the cache.
  - Events: `presence_register` (every applied write, with its outcome), `presence_move`, `presence_expire` (prunes) on nodes; `discovery_query` (latency, results, cached or not) on clients.
- Evidence: tests for each query kind, the answer cap with the full match count, the indexes checked against the records during long random runs, identical digests on three replicas after 6,000 random writes, a node silenced for 2,000 writes converging after it catches up and matching a node rebuilt from the whole log, 5,000 users queried by zone and capability with the same answer on two nodes, and the agent and cache behaviour (`tests/agent.rs`).
- Amended 2026-12-03 by DL-085: `presence_move` only when a live record changes zone; the discovery cache respects the query's limit; a user's presence operations are sent one at a time; the refresher holds a weak reference. DL-083 adds digest checkpoints to the `Digest` answer.

## DL-082. Catch-up read: what changed in some zones since a log position

- Date: 2026-12-03. Status: agreed (A). Phase 2 plan, workstream A ("the catch-up read for reconnecting clients"); for E's reconnection (decision 9, step 2). Changes `proto` (`Query::ChangesSince`, `OpResult::Changes`, `PROTOCOL_VERSION` 4), `incident::State`.
- Decision:
  - `Query::ChangesSince { zones, after, limit }` returns every incident and resource in `zones`, and every assignment to an incident in them, last written after log position `after`, each once, as last written and seen at the request's time (like the other queries). The answer carries `upto` and `complete`: the client asks again with `after = upto`, at once if `complete` is false.
  - `incident::State` keeps a change index: per zone, log position → items last written there, and per item its current position. A rewrite moves the item; a prune removes it. The index therefore holds one row per live item, not one per write, and a query reads only the asked zones from `after` on.
  - An answer stops after the log position that brings it to `limit` items (capped at 1,000), never inside one, so `upto` is exact. A complete answer is current to the node's applied position, and never behind `after`: a client that saw a later position from another node is not sent backwards.
  - It is a read: answered by an ACTIVE node from applied state, left to the peers while catching up (DL-077), and may trail the coordinator by one replication round like every read (DL-019).
- Not returned: an item written after `after` and pruned since. It expired at least `PRUNE_SLACK_MS` before the prune, so a client holding an older copy already sees it as expired by its own TTL or lease. An assignment written after its incident was pruned has no zone and cannot be asked for.
- Alternatives: a per-client log of missed updates in the cloud (state per client, and the cloud would hold what the peer layer is for); replaying log entries (exposes the log format to clients, and pruned entries break it); returning whole zones (simple, but a client back after 20 s would fetch everything every time).
- Evidence: `crates/incident/tests/changes.rs`, including a model check through 3,000 random writes and prunes from every 97th starting position (it fails if a prune forgets to drop an item from the index), paging at limits 1, 2, 3, 4, 7 and 59 never splitting an entry, and `a_reconnecting_client_catches_up_with_changes_since` over real sockets.

## DL-083. Directory digests at fixed log positions; `rm-ctl directory` and `rm-ctl find`

- Date: 2026-12-03. Status: agreed (A). Phase 2 plan, workstream A (`rm-ctl directory`); demo scenario "peer discovery". Changes `proto::PresenceAnswer::Digest` (adds `checkpoints`), `directory::PresenceState`, the node's operator channel, `rm-ctl`.
- Problem: under presence churn (300 writes/s for 3,000 users) the three nodes are almost never at the same applied position at the moment `rm-ctl` asks them, so comparing their current digests says nothing.
- Decision:
  - Every node records the directory's hash (DL-081) at each entry whose `seq` is a multiple of 1,024, after that entry's prune, and keeps the last 16. Positions and hashes depend only on the log, so they are comparable across nodes.
  - The operator command `directory` returns the node's status, applied position, record and online counts, current hash and checkpoints. `rm-ctl directory` polls the three nodes up to five times for one shared position, then falls back to the latest checkpoint all of them recorded, and prints `agree`, `DIFFER` or `unknown` (exit 0 only on agree).
  - The operator command `find online | zone Z | cap K | zone Z cap K` returns how many matched and the first 20 users; `rm-ctl find --zone --capability` asks every node and says whether they agree. It is for the demo; clients discover through `client::Presence`.
  - Both are answered from applied state whatever the node's status, so the demo can watch a rejoining node converge; `status` in the answer says whether it is ACTIVE. Being operator views, they judge expiry (`online`, who `find` lists) by the answering machine's wall clock; clients' queries use their own timestamps. The hash and the checkpoints do not depend on any clock.
- Cost: one pass over the directory per 1,024 entries on the core thread.
- Evidence: `crates/directory/tests/checkpoints.rs` (same positions and hashes on a lagging and a current node; only the last 16 kept; a checkpoint equals the live hash at its position), `rm-ctl` unit tests for the comparison, and `phase2_localhost.rs`, where a node silenced for 3 s during churn agrees with the others at a checkpoint taken after it rejoined.

## DL-084. The presence workload in `rm-loadgen`

- Date: 2026-12-03. Status: agreed (A, for E's review). Needed for workstream A's measurements and the demo; E owns the rest of the Phase 2 workload.
- Decision:
  - `--presence`: every simulated user also registers in the directory through `client::Presence`, refreshes on the config's interval, and leaves when the load ends. Off by default, so the Phase 1 sweeps are unchanged.
  - `--move-every-secs` and `--discover-every-secs`: mean seconds between one user's zone moves and discovery queries (exponential; 0 = never). Queries ask for the user's zone, its zone with a capability, or a capability anywhere, as the peer layer will.
  - What a user publishes is drawn from the seed and its `ClientId`: about 70% members, 15% responders with one or two capabilities, 10% volunteers and 5% operators, in a random zone.
  - The user's presence and its Phase 1 operations share one `Client`, so one `reqID` sequence. Registrations are spread over the warm-up (at most one refresh interval).
  - The published endpoint is `client<machine>.<process>:0`, naming the process whose peer listener will serve it (plan decision 5), until workstream B provides the listener.
  - The runners pass boolean `[loadgen]` keys as bare flags (`presence = true` → `--presence`).
- Evidence: unit tests for the seeded profile and the endpoint length; a local run of the presence sweep's u1500 configuration with one client machine (`results/dev/presence-smoke`): all 500 users registered and deregistered, and the three nodes applied the same 3,521 presence writes with the same outcomes.

## DL-085. Review fixes to the directory before merging workstream C

- Date: 2026-12-03. Status: agreed (A, review of C; Joudy to confirm). An independent review of the `phase2-directory` branch found nothing that makes the three directories diverge, and one blocking problem. Amends DL-079, DL-080 and DL-081.
- **A fast clock could take honest users offline (DL-079).**
  - Problem: the cap was 5 s past the later of the user's own expiry and the newest time of any other recent writer, and the pruning clock was the second-highest time of the last 31 writers. Two users whose clock runs ahead, any two on one client machine, moved the pruning clock with them. The reviewer's case: two users 10 min ahead among 40 honest ones. After a few minutes every honest record was pruned, and every honest refresh was `IgnoredPruned` while its client was told `Committed`. That is the failure DL-072 was written to prevent.
  - Decision: the clock is the lower median of a clock sample, for the cap (excluding the writer itself) and for pruning alike. The sample holds, for each user still writing, the latest time it claimed. A minority cannot move a median.
    - **Claims, not capped times.** Storing the capped time let the lag feed on itself: after a pause the stale median capped new writes into the past, and those capped times kept the median there.
    - **Counted at most once per `presence.refresh_ms` of the user's own claimed time,** so a user that writes more often, for example on a 2 s lease, gains no weight. A wrong but steady clock advances at the real rate, so this bounds it in real time too.
    - **Users leave the sample** when they deregister, are pruned, or go stale: some other user has made three counted writes since their own last one, about two missed rounds. An honest user refreshing on time never goes stale. The dead leave within about two rounds, however many they are.
  - Versions that failed the regression tests written for this, in order:
    - a median over the last 31 distinct writers: one fast machine whose users refresh together filled the window;
    - a median over every record: a majority that crashed without deregistering held the clock back, so their records were never pruned;
    - a median over the users that wrote within the last `max(31, records)` writes, at their capped times (the first version of this entry). A second independent review found two holes. After a pause longer than a lease, new users stayed invisible for about 0.4 times the pause, hours after a day. And a fast minority writing 5 times as often filled the window again.
  - Unchanged: the user's own expiry still counts in its cap, so a user whose only peers went quiet is never capped (`a_user_who_stops_refreshing_does_not_shorten_anyone_elses_lease`).
  - Limit, now stated in the module docs: a client `d` ahead can stay listed up to `d` past its last refresh, since each refresh may be applied up to a lease past the last one until it reaches its own clock. Bounding that by the other writers would cap the honest user above. A client more than a lease behind writes records that have already expired by everyone else's time. One more than 60 s behind the committed clock is ignored after the next prune, though it is still told `Committed`.
- **A late request from an old run could bring a user back (DL-080).** A request from another run sent before the last applied one is now ignored whether or not the record is live. Before, run 7's delayed refresh re-registered the user, with the old run's endpoint, after run 42 had registered and left.
- **`presence_move` after a lapse (DL-081).** A user registering again in another zone after its lease ran out was logged as moving. Only a live record moves now.
- **Client side (DL-081):**
  - The discovery cache served a query from an earlier, smaller one: asking for 1 user and then for 50 returned 1. It now answers only if it holds at least the limit asked for, or every user that matched.
  - A refresh chosen before a move could be numbered after it and undo the move for up to a refresh interval. A user's presence operations are now sent one at a time.
  - The refresher kept a strong reference and refreshed for ever if its `Presence` was dropped without leaving; it now holds a weak one.
- **Smaller:** the doc comments of `presence_events` and `stop_on_signal` in `rm-node` were swapped.
- **Not changed, noted:**
  - `presence_register` is logged for ignored writes too; the analysis filters on `outcome`.
  - The directory tests replay logs into bare directories. The end-to-end check through the node runtime is `crates/node/tests/phase2_localhost.rs` (DL-086).
- **Other-run rule, second review.** Ignoring another run's request sent before the last one applies only after a deregistration, not after a mere lapse: a client whose clock ran an hour fast, was set back and restarted would otherwise be locked out for an hour.
- **Catch-up read, second review (DL-082):** more than 64 distinct zones are refused rather than silently cut; an assignment written after its incident was pruned is dropped from the index rather than left at an old position; the limit's doc says an answer can exceed it by one entry.
- **Operator answers, second review (DL-083):** built with `serde_json`, so a client's endpoint cannot break the one-line JSON; `rm-ctl find` sends one timestamp to all nodes, so expiry is judged at the same moment, and reports every node even if one answers badly.
- **Analysis, second review:** `analysis/presence.py` removes each machine's clock offset before comparing times across machines, as `analyze.py` does, and counts ignored writes apart.
- Evidence: `crates/directory/tests/clocks.rs`. Four of its tests fail on the branch as reviewed: two fast users, a third of the writers fast, the old run's late refresh, and the move after a lapse. `a_majority_that_vanishes_without_leaving_is_still_pruned` guards the window's liveness, and `a_cut_answer_does_not_answer_a_larger_query` the cache fix. From the second review, four more fail on the first version of this fix and pass now: everyone leaves, then a 10-minute pause; everyone crashes, then a 10-minute or 1-day pause (new users online within three rounds either way); 20 fast users refreshing every second among 40 honest ones; a client whose clock was set back. Also `more_zones_than_allowed_are_refused_not_cut`, and an endpoint with quotes, a backslash and a newline in `phase2_localhost.rs`. All 20 tests of `cases.rs` pass unchanged.

## DL-086. Presence measured: refresh cost, convergence, agreement, failover; batching not needed

- Date: 2026-12-04. Status: agreed (A). Phase 2 plan, decision 1 and workstream A's measurements.
- Setup:
  - Sweep `experiments/sweeps/presence.toml` in the emulated lab (DL-077: six containers with 3 CPUs each and the lab's 3.3 ms round trip), 5 seeds, at commit `7ed6978`. Later commits touch no path used without an offline manager.
  - The Phase 1 incident mix at a fixed 400 ops/s, open loop, with 0, 1,500, 3,000 and 6,000 users registered on top. Each user refreshes every 10 s on a 30 s lease, moves about once a minute and asks a discovery question about every 30 s.
  - A fifth configuration silences the coordinator for 10 s, 15 s into the measured window.
  - Analysis: `analysis/presence.py` and `analysis/analyze.py`; summaries in `results/summary/presence/` and `results/summary/presence-phase1/`.
- Results (means over 5 seeds, 95% intervals in the summary):

| Users | Presence writes/s | Log entries/s | Incident p50 / p99 (ms) | Presence write p50 / p99 (ms) | Convergence p50 / p99 (ms) | Discovery p50 / p99 (ms) | Node RSS growth (MB/min) |
|---|---|---|---|---|---|---|---|
| 0 | 0 | – | 13.4 / 31.9 | – | – | – | 43 |
| 1,500 | 162 | 543 | 12.6 / 29.4 | 11.2 / 23.1 | 3.3 / 10.1 | 3.1 / 4.0 | 46 |
| 3,000 | 324 | 704 | 12.4 / 26.9 | 11.1 / 22.6 | 3.1 / 8.9 | 3.1 / 4.0 | 50 |
| 6,000 | 648 | 1,027 | 12.3 / 25.3 | 11.0 / 22.6 | 2.8 / 6.9 | 3.1 / 4.0 | 58 |
| 3,000, coordinator silenced | 324 | 704 | 12.3 / 45.8 | 11.0 / 26.1 | 3.7 / 9,626 | 3.2 / 4.1 | 101 |

  Columns:
  - Convergence: from the first to the last of the three nodes applying a committed presence entry. In the silence runs, its p99 is the silenced node applying, once awake, the entries it missed, which is about the silence's length.
  - Discovery: queries answered by a node, not the client's cache.
- **Decision 1 verdict: refresh batching is not needed at these loads.** Presence writes add up to 648 writes/s, and the log takes 1,027 entries/s in all. The incident latency did not rise: its p50 is flat, and its p99 fell from 31.9 to 25.3 ms. The fall is likely because busier nodes and replication spend less time waking up; this is not verified. At the defaults, batching would matter only beyond the emulated lab's saturation, about 1,000–1,500 requests/s of planning work (DL-077).
- **Agreement.** Over 474,000 committed presence entries, every one was applied by all three nodes with the same outcome: none missing, no mismatch, none ignored. That includes the five runs where the coordinator was silenced and the woken node caught up.
- **Service under failure.** 16,125 presence writes were committed while the coordinator was silent. Phase 1 behaviour is unchanged under presence load:

| Measure | With presence load | Phase 1 `failure` sweep |
|---|---|---|
| Failover | 0.5 s | 0.5–0.67 s, at 200–1,000 ops/s |
| Detection | 0.23 s | |
| View removal | 0.33 s | |
| Rejoin and catch-up | 0.33 s, 7,184 entries | |
| False suspicions or wrongful removals | none in 25 runs | |

- **Memory: a limit.** The log is held in memory and never truncated (DL-022), so node memory grows by about 43 MB a minute at 400 ops/s, and 58 MB a minute with 6,000 users. That bounds a single run of the cluster to tens of minutes at these rates: an hour at 6,000 users is about 3.5 GB per node. Sweeps restart the nodes for every run, and the demo runs for minutes. A long-lived deployment would need log compaction behind a snapshot, which is out of this project's scope.
- **Not measured here** (owner C): expiry accuracy and how often an answer contains a user who already left.

## DL-087. Offline operation completed: link states, outbox replay under original ids, catch-up, conflicts

- Date: 2026-12-04. Status: agreed (A, completing E at the team's request). Phase 2 plan, decisions 9 to 11. Workstream E's first version (Sara, commit `0a8d1b4`) was merged with its outbox, version vectors and offline switch. An independent review found that it was an interface, not yet connected to the cloud, and that it had bugs:
  - a queued write's sequence number was never completed, so `ackedUpTo` stalled for good (DL-048);
  - there was no way to replay under the original request id;
  - writes made while reconnecting were lost;
  - the switch did not stop requests already in flight;
  - version vectors were compared by request id, so a real concurrent update went unnoticed;
  - the "reconciliation delay" measured the time spent offline.
  The work was completed on the integration branch.
- Decision (details in `docs/workstream-e-phase2.md` and `crates/client/src/offline.rs`):
  - **Link states.** Each client process's link is Online, Offline or Reconnecting.
    - Offline: new writes join the outbox under their own request id, and their sequence number stays outstanding. Reads are answered from the local cache if it can, otherwise refused, and take no sequence number. A request in flight stops being sent and its replies are ignored; a write among them joins the outbox under the same id.
    - Reconnecting: new writes queue behind the outbox.
    - Presence operations are not queued, so an offline user lapses from the directory.
  - **Reconnect:**
    1. catch up through `ChangesSince` from the cache's position;
    2. log a `concurrent_update` for each queued update whose target the cloud changed after it was queued (the owner's change still goes in: decision 9);
    3. replay the outbox in order, each request under its original id, which is idempotent through the request table (I1); log a `refused_on_replay` for each replay the cloud refuses, and drop and count entries whose TTL ran out;
    4. go online, under the outbox lock, once the outbox is empty;
    5. catch up again.
    If the cloud cannot be reached, the link goes down again and the outbox keeps the rest.
  - **The cache** holds the process's zones as last committed, each item with the log position of its last write. `Changes` now carries that position per item; it changes A's type (DL-082) before it was ever released. The cloud's position is the authority (decision 10). Version vectors are kept for peer copies (B).
  - **The outbox** is also logged to a file, one JSON line per write, and emptied once drained.
- Plan order changed: the plan's reconnection replayed first and caught up second. Catching up first is what lets a conflict be detected, because the client cannot learn the log position of its own replayed write. The second catch-up then brings in the replayed writes.
- Cost measured in the smoke run (one client machine with 4 processes, 10 s offline episodes):
  - median reconciliation delay 1.9, 3.4 and 6.1 s at 200, 400 and 800 ops/s;
  - 583, 1,289 and 2,730 writes replayed per episode;
  - 94–96% of offline reads answered from the cache.
  The delay is mostly the outbox replayed one request at a time. That keeps each user's order and the queue rule simple. Replaying different users in parallel, each user in order, would shorten it; this is left as a known limit.
- Load generator:
  - Flags: `--offline-secs`, `--offline-every-secs`, `--offline-first-secs`, `--cache-sync-secs`.
  - Each process takes its own link down; the cache is brought up to date every 2 s while online.
  - The summary counts operations made offline apart, and they stay out of the latency histogram.
- Also from the review of the merged branch:
  - `runtime_localhost.rs`: the serial lock and the two fixed 5.5 s sleeps were removed (the file is back to about 6 s from 29 s), and the threefold CPU oversubscription in `no_false_suspicion_while_planning_saturates_every_core` is restored. A silence the coordinator refuses for its rejoin margin is retried for up to 8 s instead. Sara's view-equality check and non-coordinator victim are kept.
  - The event kinds for B and D were removed; their owners add them.
  - The design-matrix `offline.toml`, which the runner read as a plain Phase 1 run, was replaced by a real sweep.
  - The root handoff file was folded into the docs.
- Evidence:
  - `crates/client/tests/offline.rs`: ids and `ackedUpTo` through queue and replay; a write in flight when the link goes down; writes made while reconnecting; obsolete entries.
  - Unit tests in `offline.rs`.
  - `an_offline_client_reads_its_cache_replays_its_writes_and_reports_the_conflict` against three real nodes, 6 of 6 runs.
  - `analysis/test_phase2_offline.py`.
  - The smoke run above: every episode reconciled.
- Amended 2026-12-04 after an independent review of this completion. Nothing it found made the nodes diverge. The fixes:
  - **Stranded writes.** The link was checked outside the outbox lock, and the outbox file was written before the lock was taken. A write could join the outbox just after reconnect put the link up: left there while the process was online, replayed after newer writes at the next episode, or never. A write is now queued only under the outbox lock, and only if the link is still down; reconnect puts the link up under that same lock. The analysis reports `stranded` (queued minus replayed and dropped) per run, which must be 0; it was 0 in all 30 episodes of the earlier smoke run.
  - **Link races.** Every link change is now a compare-and-swap. Before:
    - an operator's `go_offline` during the drain was overwritten when the drain put the link up;
    - two concurrent reconnects could both replay, and both pop, so one entry was lost.
    Now only one reconnect runs at a time, and an entry is removed by id.
  - **An entry that cannot be encoded** (larger than a frame) kept the process offline for good. It is now dropped as `unsendable`.
  - **Replay timestamps.** Replays kept their original timestamps. During a long episode they can be most of the cloud's last 31 writes, so they dragged the committed clients' clock (DL-072) back by up to the episode's length, beyond its 5 s slack, for every client. A replay now carries a fresh timestamp; obsolescence is still judged by the original one.
  - **Counting across attempts.** A failed reconnect logged a fresh `offline_start` and lost its counts. Its conflicts were logged again on the next attempt. Attempts now continue one episode, with totals kept across them, and each conflict is logged once.
  - **Closed-loop livelock.** A closed-loop user with no think time spun without yielding while offline; it now pauses 10 ms.
  - **Cache.** Cached resource reads release expired holds, as the cloud does, and the cache prunes what expired over a minute ago.
  - **Analysis.**
    - Replays and catch-up reads are logged with phase `reconcile`, so `analyze.py` leaves them out of latency and throughput.
    - Only episodes that begin in the measured window count.
    - The delay plot has one panel per series.
  - **Sweep.** It gained an r400-d10 point, so the update-rate series has three points.
  - **Documented limits:**
    - the conflict window is from the last catch-up, up to 2 s before the link went down, to the first catch-up after it. Changes in that span count even when they are the user's own, and later ones are missed;
    - a serial replay converges only while a process writes more slowly than it replays;
    - "down" means no request or reply; the TCP connections and the round-trip probes stay up.
  - Evidence: `going_offline_during_the_replay_is_respected_and_nothing_is_lost`, `two_reconnects_at_once_do_not_replay_or_drop_twice`, `an_entry_that_cannot_be_encoded_is_dropped_not_kept_forever` (client), `nothing_is_queued_once_the_link_is_up_again` (unit), and `analysis/test_phase2_offline.py` (warm-up episode excluded, `stranded` = 0).
- Measured 2026-12-04 in the emulated lab: sweep `experiments/sweeps/offline.toml` at commit `a08066f`, 5 seeds, 30 runs; analysis `analysis/phase2_offline.py`, summary and figure in `results/summary/offline/`. Every client process went offline for x seconds about every 20 s while the rest of the load ran.

| Configuration | Episodes | Delay p50 / p95 (s) | Replayed / episode | Fetched / episode | Concurrent updates | Refused on replay |
|---|---|---|---|---|---|---|
| 5 s offline, 400 ops/s | 131 | 3.1 / 3.7 | 233 | 5,563 | 291 | 18 |
| 10 s offline, 400 ops/s | 100 | 6.3 / 7.1 | 458 | 10,202 | 588 | 16 |
| 20 s offline, 400 ops/s | 70 | 9.1 / 13.3 | 713 | 16,249 | 1,050 | 12 |
| 10 s offline, 200 ops/s | 108 | 2.6 / 3.1 | 183 | 4,294 | 270 | 1 |
| 10 s offline, 800 ops/s | 62 | 17.7 / 31.9 | 1,512 | 32,525 | 873 | 286 |

  - **Correctness.** All 571 episodes reconciled. None was left unreconciled, and 0 writes were stranded: every queued write was replayed or dropped, and none was obsolete. 96–98% of offline reads were answered from the cache.
  - **Refused on replay.** Every refusal (356 in episodes that began in the measured window, 585 counting warm-up and drain) was the planner's re-plan cap under contention ("resources kept changing; please retry", DL-063), the same refusal online clients get at these rates. None was a conflict with an offline change, and the client does not retry them.
  - **The delay is the serial replay.** In the lab one replay costs about one commit, about 11 ms (DL-086's presence writes), so a process replays at most about 90 writes a second. At 800 ops/s a process writes about 63 a second while reconnecting, close to that bound. The delay therefore grows faster than the backlog: 17.7 s at the median and 31.9 s at p95 for 10 s offline. Every episode still converged.
  - **Fix, not built:** replay different users in parallel, each in order. Order matters only per user, so this keeps the guarantees and divides the delay by the number of users with queued writes. The queue rule (online only when the queue is empty, under its lock) is unchanged by it.
- Consequence of the fresh replay timestamp, not a bug: a report or offer queued offline is stored with the replay time as its report time, so its TTL or lease starts at the replay. It lives up to the time offline plus the reconciliation delay longer than the user asked, about 20–30 s in the sweeps. Everything still goes through the log, so the nodes agree.
- Known, not fixed (stats only, suspected in review, not reproduced): if `go_offline` lands while a reconnect is finishing its last catch-up, a second reconnect can begin before the first clears the episode's totals. The second episode's counts can then be merged into or wiped by the first's. The outbox is not affected, since entries are removed by id. `rm-loadgen` calls these in sequence, so its numbers cannot be affected.

## DL-088. Peer transport and bounded dissemination: one listener per process, acknowledged streams, gossip with a direct baseline, pending updates

- Date: 2026-12-04. Status: proposed (B, Hanna); reviewed and amended at integration by DL-091, which also corrects the offline rows of the loopback measurement below. Phase 2 plan, decisions 5, 6 and 7, and the interfaces "Peer messages" (B → C, D, E), "Offline switch" (E → B) and "Config `[p2p]`". Adds `crates/peer`; changes `proto` (new module `peer`, `[p2p]` config, eight event kinds, all additive; `PROTOCOL_VERSION` unchanged, since the cloud channels did not change). Details: `docs/workstream-b-phase2.md`.
- Decision:
  - **Endpoints (decision 5, as recommended).** One `PeerNode` per client process, listening on one TCP port. That `host:port` is the presence endpoint of every user of the process; a user is named by its `ClientId`, whose `(machine, process)` is its process (`ProcId::of`).
  - **Transport.** One outbound connection per peer process, frames as on the cloud channels (4-byte length, postcard). Reliability is the nodes' link design (DL-014, DL-054) carried over to `PeerFrame`: numbered streams, cumulative `ack_up_to`, retransmission after 200 ms with doubling to 1.6 s, duplicates dropped, bare acks after 20 ms. A new stream always opens with a hello, so a restarted process is accepted, and a stray frame of an old stream cannot reset the receiver.
  - **Peer failure detection.** Client processes have no membership view, so the link decides alone: a peer is Down after 3 s without acknowledgment progress while messages wait, or after 5 resends of one message. Updates waiting on the link are then held for their addressees, and a hello on a fresh stream probes the peer every 0.5 s, doubling to 5 s. Any frame from it makes it Up, and what was held is delivered.
  - **Messages (`proto::peer`).** `Hello`, `Subscribe`, `Update`, `Pending`, `Ack`. An `Update` carries `UpdateId = (origin ClientId, origin seq)`, the zone, `hop`, `hop_limit`, the origin's send time, an expiry, the copy's version (cloud `seq` plus a version vector, decision 10), a `speculative` label (decision 7), and one of five payloads: incident summary, incident update, resource offer, assignment update, acknowledgment.
  - **Subscriptions.** A user follows a zone if its process said so (hello or subscribe), or if the latest discovery answer for the zone lists it there.
  - **Dissemination (decision 6).** `p2p.strategy = "gossip"`: the origin sends to at most `f` subscriber processes; a process forwards an update once, on first receipt, to at most `f` more while `hop < h`, never back to the sender's or the origin's process. `"direct"` (the baseline): the origin sends to every subscriber process and nobody forwards. A receiver drops duplicates (seen set, 60 s), stale copies (past their expiry, or older than the seen set remembers) and obsolete copies (a newer version of the item is already here).
  - **Fan-out counts processes, not users.** A receiving process delivers to all of its users that follow the zone, so two copies to two users of one process would be one useful copy and one duplicate.
  - **Pending updates (decision 9, step 3).** The sender holds updates for a user whose process is Down, at most `R = 32` per user and never past the item's expiry or 120 s. A newer version of the same item replaces an older held one; concurrent versions are both kept. Held updates go out in order on the user's process's hello.
  - **Offline switch.** The peer layer obeys E's `OfflineManager`: while the link is `Offline` it sends nothing and drops every frame unacknowledged, and it refuses to publish. When the link leaves `Offline` it resends at once and says hello to every known peer, which delivers what it held.
- Alternatives:
  - A listener per simulated user: rejected in the plan, since thousands of sockets per machine. One per process keeps sockets bounded by processes.
  - Relying on TCP for delivery: rejected for the reason DL-014 gives. A process that is offline (or silenced) accepts TCP data and drops it.
  - Gossip with pull (anti-entropy) for completeness: not built. The cloud's catch-up read (DL-082) already recovers committed items, and push-only gossip keeps the bound simple to state and check.
  - Fan-out in users: rejected, as above (duplicates by construction).
  - Holding pending updates only at the origin: simpler, but an update already in flight to a forwarder's target that went Down would be lost. Holding at whichever sender saw the failure loses none; the cost is that several senders can hold for the same user, each up to `R`.
- Evidence:
  - `crates/peer`, 35 tests:
    - unit: link, seen set, dissemination rules, versions;
    - over real sockets: `tests/transport.rs`, `tests/dissemination.rs`, `tests/pending.rs`;
    - with three real nodes: `tests/cloud.rs`.
  - Repeated runs passed every time: the socket tests 20 times, the cloud tests 15 times, after two test-only fixes. Discovery is now retried, because a read can trail a fresh registration by one replication round (DL-019); and the test's node ports are now below the ephemeral range.
  - `proto`: round trip of every peer message in both wire formats, and the `[p2p]` validation.
  - The whole workspace: 303 tests pass, none fail.
- Measured: no peer payload through the cloud (`tests/cloud.rs`, three real nodes on one machine). 200 updates of about 2 KB from one process to two others made 826,600 peer bytes. The nodes' TCP receive counters grew by 570–870 B each, which is node-to-node bookkeeping, with 0 client requests and 0 client-to-cloud bytes.
- Measured: the dissemination sweep (`rm-peer-bench sweep`, `results/summary/p2p/`). One machine with 2 CPUs, loopback; N processes with one user each, Z zones; 600 updates per run at 300/s; 3 seeds; 60 runs, 36,000 updates, 550,574 deliveries.
  - **Exactly once, bounded.** No process delivered an update twice in any run, and no update travelled more than `h` hops.
  - **Direct fan-out reaches everyone.** It reached every subscriber in every run, with one copy per delivery. The origin's cost is the zone's size: 7, 15 and 63 copies per update for zones of 8, 16 and 64 processes.
  - **Gossip bounds the origin's cost** at `f` copies whatever the zone's size. Reaching everyone needs roughly `f + f² + … + f^h` well above the zone's size, and costs duplicates:

| Zone (processes) | Gossip f, h | Delivery ratio | Copies per update | Duplicate rate |
|---|---|---|---|---|
| 8 | 3, 3 | 0.993 | 21.8 | 0.68 |
| 8 | 4, 3 | 1.000 | 31.3 | 0.78 |
| 16 | 3, 3 | 0.906 | 29.4 | 0.54 |
| 16 | 4, 3 | 0.984 | 50.0 | 0.71 |
| 64 | 3, 3 | 0.452 | 36.3 | 0.22 |
| 64 | 8, 2 | 0.705 | 70.8 | 0.37 |

  - **Latency** without offline peers was below 1 ms at p50 in every configuration on loopback, and at most 6.7 ms at p99 (64 processes on 2 CPUs).
  - **Offline peers.** A quarter of the processes were offline for a third of each run:
    - direct fan-out still delivered 100%: 345 updates held per run on average, every one delivered after the process's hello, at a median of about 0.73 s after publication;
    - gossip delivered 98.3%. Forwarders held up to `R` updates each for the same user, and 153–266 per run were dropped at the retention limit.
- Consequence for the defaults: in the lab, a zone's subscribers live on at most 3 × K client processes (three client machines with K processes each, DL-039). Direct fan-out then sends a handful of copies per update and reaches everyone. Gossip pays off only when a zone's subscriber processes outnumber what an origin can afford to send. The default stays `gossip` (`f = 3`, `h = 3`) as the plan's design, and `strategy = "direct"` is one config line. Measuring both on the six machines needs `rm-loadgen` to run a `PeerNode` (not done; see `docs/workstream-b-phase2.md`, "Not done").

## DL-089. Leases, speculative claims and reconciling (workstream D)

- Date: 2026-12-03. Status: proposed (D); superseded in part by DL-090. Written as DL-078 on the workstream branch and renumbered at integration, since DL-078 is the presence write path and DL-088 the peer layer (B). Phase 2 plan, decision 8. Kept as written; DL-090 records what the integration review changed.
- A new op family lets a client claim units of a resource for a client-held lease: `ClaimResource`, `RenewLease`, `ReleaseLease`, and `ResolveReconciling` for the resource owner. The claim path is the planner path: pure functions in `crates/incident/src/claims.rs`, routed from `planner::plan`, applied by `state::apply` through two new writes `PutLease` and `DeleteLease`.
- One invariant keeps the units safe:
  - `capacity == available + Σ holds.units + Σ active leases.units`.
- Conflict policy:
  - Online claim (`seen_version == None`): first committed wins; a second overlapping claim is refused immediately.
  - Speculative claim (`seen_version == Some(v)`): the client claimed offline against version `v`. If the units are free when the coordinator sees it, the claim commits as a normal lease. If they are not, the claim still commits and is marked `reconciling_with` the overlapping lease; the other lease is updated to point back. Both leases stay live until one is released, one expires, or the resource owner picks a winner with `ResolveReconciling`.
- Reconciling pair:
  - visible to queries (`Query::Lease`) and to peer updates, carries both claimants;
  - ended by the owner's decision, by a release, or by expiry of either lease;
  - never silently hands units to the loser: both leases record the same units until the pair is resolved, and no third claim can overlap either while `reconciling_with` is set.
- Leases are kept in the planning snapshot (`Snapshot::leases`), so a plan that reads a resource sees the leases it would conflict with without a second map lookup.
- Tests cover every ordering in the plan's "done when":
  - both online: first wins, second refused;
  - delayed: same as both online, by commit order;
  - one offline: speculative against a taken resource goes reconciling;
  - both offline: both speculative commit and end up reconciling with each other;
  - owner resolves, and renew/release only by the holder.
- Limits:
  - `ResolveReconciling` only names a pair; three-way reconciling is left out and would need another visit to the policy.
  - A speculative claim that arrives after a resource has been pruned is refused; there is no reconciliation against a pruned resource.

## DL-090. Claims integrated: leases as holds, every claim writes its item, task claims, speculative claims from the client

- Date: 2026-12-04. Status: agreed (A, integrating D at the team's request). Phase 2 plan, decisions 8 to 10; spec p. 3 ("resources and response tasks should be claimable through a time-limited lease or reservation"). Workstream D's branch (Youssef, commit `0dc61ed`, DL-089) was merged with its operations, its policy and its tests. (Commit messages on the integration branch call this entry DL-089 and Youssef's DL-088: both moved up one when workstream B's DL-088 reached `main` first.) Reviewed at integration, it had these problems:
  - **Over-commit.** A claim wrote only its lease, so the resource's version did not change. The coordinator checks only the versions of what a plan read (I3), so two claims planned against the same state both committed, and together took more units than the resource had. The planner did not count leases either: it gave leased units to incidents.
  - **Pairs that never ended.** Releasing one lease of a pair left the other marked `reconciling_with` a lease that no longer existed. Expiry did the same. A renewal could extend a pair past its first claim. A pair counted the smaller id's units, which is wrong when the two claims differ.
  - **No task claims,** which the spec and plan both ask for.
  - **Not connected.** Nothing sent a speculative claim, so the client, load generator, demo and measurements had no claim path. Leases were never pruned. The protocol version was unchanged although the encoding changed. After the merge it did not compile, since the coordinator's version map did not cover the new writes. A 1,099-line copy of the commit as a patch file was at the repository root (removed).
- Decision (`crates/incident/src/claims.rs`; details in `docs/workstream-d-phase2.md`):
  - **Resource leases are holds.** A lease on a resource is backed by a `Hold` on the resource with the lease's id, written in the same entry as the lease. `capacity == available + Σ holds.units` then covers leases too. The planner never gives leased units to an incident, and a lease's units come back at its expiry exactly as an assignment's do (`release_expired`).
  - **Every claim writes its item.** A resource claim writes the resource. A task claim writes the incident, unchanged. So two claims planned against the same version of an item cannot both commit: the second is stale and is planned again, against the first.
  - **Every lease has its own version.** The coordinator versions `PutLease` and `DeleteLease` by lease id, so renewals, releases and resolutions read the leases they change and cannot both commit.
  - **Tasks.** `Op::ClaimTask` claims the response task of an open incident, one responder at a time, with the same policy. The incident's reporter resolves a pair.
  - **Conflict policy** (decision 8):
    - Online: the first committed claim wins, a second is refused at once.
    - Speculative (made offline, carrying the version the client last saw): granted if the item is still free, even if it changed, so it is reconciled automatically. If what it needs is held by a lease the client could not have seen, both leases move into `Reconciling`, each naming the other, and the item is not given twice: the resource holds what the larger claim needs, not both.
      - "Could not have seen": granted after the version the claim carries (`Lease::granted_at`, the log position that granted it, set by every node on apply), held by another user, and still backed by its hold.
      - Refused otherwise, like an online claim: a lease the client saw, its own user's lease, units held by assignments (emergency dispatch keeps its units), or a pair already in `Reconciling` (a pair has two claimants at most).
    - A pair ends when the item's owner resolves it (`ResolveReconciling`), when either claimant releases (the other gets the item), or at expiry. The later lease never outlives the earlier one, and a lease in `Reconciling` cannot be renewed, so a pair cannot outlast its first claim.
    - Visible to every client: `Query::Lease` and `Query::Claims(item)` show both claimants of a pair, and leases are in the catch-up read (`ChangesSince`), so a client's cache, and later its peers, see pairs too. A release that ends a pair answers `Released(Some(the other lease))`.
  - **Time.** A lease is timed and judged at the plan's time, like holds (DL-072), so a client whose clock is fast gains at most 5 s. Queries about leases judge them at the same kind of time (`plan_time` of the asker's timestamp). Found in the demo: with few requests the committed clock lags real time, and a lease judged by the asker's own clock looked over while every plan still held it.
  - **Client** (`crates/client/src/middleware.rs`). A claim made while the link is down is queued as speculative, against its item's version in the cache (`Version` = the log position of the item's last write), 0 if not cached. A claim already sent when the link went down is queued as sent, online: it may have been committed as one. On replay, a claim moved into `Reconciling` or refused is a `conflict` (`reconciling`, `speculative_refused`) and counted in the `reconciled` event. Every answered claim, renewal, release and resolution is a `lease_claim` event.
  - **The load generator's users** claim targets that look free in their cache. The offline claimant never releases a speculative lease, so it waits for the owner or the expiry. The online claimant does not know its lease was paired and releases it about half the time, which ends the pair by release. Owners look every 2 s, in their cache (brought up to date every 2 s, leases included), for pairs on any item they own, and keep the earlier claim. It acted on the state as it was; the later one, made offline, did not.
  - `PROTOCOL_VERSION` 5.
- Consistency model for claims:
  - Online claims are serialised by the log and the version check, so they are linearizable: a granted claim holds units no other committed claim holds.
  - Speculative claims are the one place the system accepts a decision made against stale state. It accepts it only as a visible, bounded `Reconciling` pair, or refuses it.
  - The client's version vectors (DL-087) are not used for claims; the cloud's version is the authority (decision 10).
- Limits:
  - **Pairs only.** A third speculative claim on a pair is refused, not reconciled three ways.
  - **Tasks are claimed only while the incident is open,** waiting for resources. The planning snapshot holds only open incidents (DL-058). A task lease is the responsibility for the incident's response, not its resource units, so the planner's dispatch of units to the incident does not end it or conflict with it, and the lease stays valid.
  - **Dispatch wins** over a speculative claim on units it holds. That conflict is resolved automatically, by refusal.
  - **Owner offline.** The pair waits, or ends at expiry.
  - **The client is trusted** to report the version it saw, as it is trusted with its timestamps. A client that sent an old version could contest a lease it had seen.
  - **The catch-up lists a lease as last written.** A released or resolved lease is not listed again, so a client's cached copy may outlive it until its expiry.
  - **Cost.** A claim scans every lease to find those on its item. Leases are few beside resources and incidents (one per claim in its lease time), and they are copied with the snapshot.
- Evidence:
  - `crates/incident/tests/claims.rs`: 29 tests against a stand-in coordinator that rejects stale plans and plans them again. They cover:
    - every ordering of two claims (both online, planned together, delayed, one offline, both offline);
    - each way out of `Reconciling`;
    - tasks;
    - a release and a resolution planned together;
    - the planner and leased units;
    - pruning;
    - the lagging and the fast clock, and claims alone keeping the committed clock moving;
    - a late task renewal after another user's claim;
    - a speculative claim against a lease it had seen, its own lease, and a lease that lost its hold to a plan made at a later time;
    - leases in the catch-up read;
    - 60 random interleavings of 120 claims, releases, renewals and resolutions planned against old snapshots, checking after every commit that no unit is given twice.
    Removing the version check from a claim fails three of them, the interleavings included; removing the hold check from pairing fails one.
  - A second review (same day) found the policy gaps fixed above:
    - `seen_version` was not compared with anything, so any claim carrying one could put another client's lease in `Reconciling`, its own included;
    - a lease could be paired after losing its hold;
    - the unclamped timestamp let a fast clock lengthen a lease;
    - `Reconciling` was not in the catch-up;
    - an online claim was made speculative if the link dropped while it was being sent;
    - the measurement mixed pairs ended by the owner, by a release and by expiry.
  - `crates/node/tests/phase2_localhost.rs`, `a_conflicting_claim_made_offline_ends_in_reconciling_and_its_owner_resolves_it`: against three real nodes.
  - `rm-loadgen conflict`: demo step 9.
- Measured 2026-12-04 in the emulated lab: sweep `experiments/sweeps/conflict.toml` at commit `4947bc2`, 5 seeds, 35 runs, all complete; analysis `analysis/phase2_claims.py`, summary and figure in `results/summary/conflict/`.
  - The load: 400 ops/s, a fifth of them claims (about 60 claims and 20 task claims a second), 10 s leases, offline episodes of 10 s about every 20 s.
  - **Claim latency does not depend on contention or on offline claimants:** 13.0 ms at the median and 20.7 ms at p95 in every configuration, one commit (DL-086's presence writes take about 11 ms).
  - **The race itself is rare.** Two claims planned against the same version, with the second planned again, are 0.8–1.0% of online claims.
  - **Most refusals are claims on items already held.** Users claim what looked free in a cache up to 2 s old. With 2, 8 or 32 targets, 77%, 61% or 34% of online claims were refused because the item was held when they were planned. The holder was an earlier lease, or, for a resource, an incident's assignment: the targets are ordinary offers, which the planner also dispatches, and the refusal does not say which held the units. Either way the item was committed to someone first, and the claim was refused, not put in a conflict state.
  - **Speculative claims, half the processes going offline:**

    | Targets | Moved into `Reconciling` | Granted although the item changed |
    |---|---|---|
    | 2 | 14% | 4% |
    | 8 | 26% | 8% |
    | 32 | 31% | 18% |

    The rest were refused: held by what the client had seen, by assignments or by a pair (about 44% at 8 targets), or the item was no longer claimable (about 19%). With fewer targets, more claims find a pair already formed, which they may not join.
  - **Share of claimants going offline** (25%, 50%, 100% of processes, 8 targets): 24–29% of speculative claims went into `Reconciling`, and 8–9% were granted although the item changed.
  - **Leaving `Reconciling`.** Of 7,650 pairs:
    - 65% were resolved by the owner, at a median of 2.3–2.9 s per configuration. That is the owners' 2 s period plus the cache's 2 s sync, not a cost of the cloud.
    - 32% ended at expiry, at a median of 4.1–6.7 s. The later lease ends with the earlier one, which had on average half of its 10 s left, and owners cannot resolve while their own process is offline: 40% ended this way when every process went offline.
    - 3% ended by a release.
- Fixed after the sweep (not in the measured binaries), from a second review:
  - **Lease entries fed plan times into the committed clients' clock.** Plan times are at most 5 s past that clock, so with traffic made only of claims it would lag ever further. Leases now carry the request's timestamp (`requested_at_ms`) for it. In the sweep, reports were half the entries and set the median.
  - **The cache answered "no claims" offline** for an item it does not hold; that is now a miss.
  - **A speculative task claim could contest a lease already superseded** by a plan made at a later time. It now contests the lease granted last.
  - **An owner's resolution that could not be sent** was not tried again.
  - **A re-queued online claim refused on replay** was labelled speculative. The analysis already left such claims out.
  - Not re-measured. The first changes only what the clock is fed, and reports set its median in the sweep. The resolution retry may move some pairs from "ended at expiry" to "resolved by the owner". A resolution queued offline and replayed later still logs no `lease_resolved`, so it counts as an expiry.
- Fixed after the final review of the PR: **a late renewal of a task lease could take the task back.** A task has no hold for a newer claim to take, so a renewal planned at an earlier time than a claim that found the lease over still extended it, and the task had two responders. A task renewal is now refused if another live lease holds the task, and it reads and writes the incident as a claim does, so the two cannot both commit (`a_late_renewal_cannot_take_back_a_task_someone_else_claimed`). Not in the measured binaries; the sweep renews no leases.
- Limit (DL-072): a request stamped up to 5 s ahead of the committed clock can find a resource lease already expired, release its hold and give the units away up to 5 s before the holder's own view of the expiry. Leases are as exact as the clients' clocks.

## DL-091. Peer layer integrated: crate root, review fixes, rm-loadgen runs it, demo step 7, lab measurements

- Date: 2026-12-04. Status: agreed (A, integrating B at the team's request). Phase 2 plan, decisions 5–7, 9 and 11; spec p. 3 (direct P2P after discovery, bounded dissemination, pending updates) and p. 6 (the "Direct P2P exchange" scenario).
- **The push.** Workstream B (Hanna, DL-088) reached `main` without review and without the crate root. `crates/peer/src/lib.rs` was missing, so `main` did not build. It was added (PR #6), with the modules and re-exports that the crate's code, its tests and `rm-peer-bench` use. `docs/workstream-b-phase2.md`, cited by DL-088, was missing too; it is now written.
- **Review findings, fixed:**
  - **A short silence ended in a false Down.** A peer offline for less than the 3 s timeout got nothing resent when it came back: the sender's backed-off retransmission fired only after it returned. The receiver could not acknowledge past the gap, so the sender marked it Down, held its updates and sent them twice. A fresh hello now makes the sender resend at once if the link to that peer has waited one retransmission interval without progress. Regression test: `a_peer_back_from_a_short_silence_is_resent_to_at_once_not_marked_down`.
  - **Held once per user.** An unreachable process was held for once per user that follows the zone. A process with 200 followers stored each update 200 times, against `R` and the 4,096-addressee cap, and received 199 duplicates. It is now held for once per process; that process delivers to all its followers, as the dissemination already did (`an_unreachable_process_is_held_for_once_however_many_users_follow`).
  - **Restarts reused ids.** A restarted process numbered its updates from 1 again, and its peers dropped them as already seen for 60 s. Its stream ids were derived from the seed and port only. Both now include the process's start time.
  - **Peer traffic resumed while the link was Reconnecting,** before the cloud's catch-up and the outbox replay. Decision 9 puts the peers' pending updates last. The offline gate now waits for Online.
  - **The gossip bound in the docs** was `1 + f + … + f^(h-1)`; it is `f + f² + … + f^h` sends.
- **The loopback offline rows** (DL-088, "a quarter of the processes offline for a third of each run") measured the first bug, not holding for an offline peer. The bench shortened the peer timeout to 1 s, and every offline window (200 updates at 300/s, 0.67 s) was shorter than that. The lab sweep below measures offline peers at 10 s with the default timeouts.
- **Known, not fixed:**
  - `ack_up_to` does not name the stream it acknowledges, so an acknowledgment of an old stream still in flight can acknowledge messages of a new one; the peer timeout recovers the link.
  - `Subscribe` replaces a user's zones and can arrive out of order after a silence.
  - Zones a user declared are not forgotten when its process leaves.
  - See `docs/workstream-b-phase2.md`, "Known limits".
- **In `rm-loadgen`** (`crates/loadgen/src/p2p.rs`, `--p2p` with `--presence`):
  - **Endpoint:** each worker runs one `PeerNode` at an address of its machine the cloud can reach, which is its users' presence endpoint; users follow their zone, and their new zone when they move.
  - **Incident summaries:** a committed report is published by its user to the zone's followers, found through the directory (one read per zone every 2 s at most).
  - **Acknowledgments:** a follower acknowledges one summary in ten.
  - **Logging:** `p2p_zones` every 5 s, so the analysis knows who should have received each update. Worker summaries carry the peer counters and the client-to-cloud bytes.
- **Demo step 7** (`rm-loadgen p2p-demo`):
  - discovery through the directory;
  - incident summaries with a 2 KB photo and an acknowledgment, directly between two processes;
  - one update held for the offline process and delivered on its return;
  - a resource offer;
  - the bytes. In one illustrative local run, about 43 KB went between the peers, and the only cloud traffic after discovery was presence refreshes. This is not a committed measurement.
- **A second review (read-only, same day), fixed before any lab measurement:**
  - **Measurement:**
    - The analysis dropped the run without the peer layer, so the bytes comparison had no baseline.
    - It mixed held deliveries into the live latency.
    - It did not check B's "done when": no update delivered twice by a process, and no hop past `h`.
    - It compared the clients' whole-run bytes.

    It now:
    - keeps the baseline;
    - reports live and held latency apart, the number of updates delivered more than once, and the largest hop;
    - compares, over the measured window, the nodes' received bytes per client request with and without the peer layer, against the peer bytes.
  - **End of run.** Workers stopped the peer layer about 1 s after the load, so updates held for a process still offline then were lost and counted as misses. The peer layer now stays up to the end of the drain in every process.
  - **Resource dissemination** (spec p. 3, "incident/resource dissemination"; decision 7). Only reports were shared. A committed offer is now published as a resource offer, and each assignment a plan made as an assignment update.
  - **The resend on a fresh hello reset the failure timer,** delaying Down for a peer that answers hellos but never acknowledges. It now resends without touching the timer.
  - **The demo** now checks that B is in the directory's answer, and says the cloud bytes it shows are presence refreshes.
  - **Tests:** `crates/loadgen/tests/p2p.rs` runs two workers with `--p2p` against three real nodes. They exchange incident summaries, resource offers and acknowledgments, and no node logs a peer event.
- **Measurements:** `experiments/sweeps/p2p.toml` and `analysis/phase2_p2p.py`; the lab results are in DL-092, from the final runs on the merged code.
  - `f` and `h` vary together, and `f` alone at 24 processes. The loopback sweep (`results/summary/p2p/`) varies `h` alone.
  - Runs with the peer layer also make discovery reads, up to one per zone every 2 s per process. These count as client requests at the nodes, so the nodes' bytes per request show the direction, not an exact zero. The direct evidence that peer payloads never reach the nodes is that no node logs a peer event (`crates/loadgen/tests/p2p.rs`), and the nodes' counters in `crates/peer/tests/cloud.rs`.


## DL-092. Final Phase 2 measurements on the merged code

- Date: 2026-12-05. Status: agreed (A). Phase 2 plan, "Planned sweeps"; the measurements of DL-086, DL-087, DL-090 and DL-091.
- **Runs.** Every Phase 2 sweep was run again once all five workstreams were merged:
  - presence (25 runs), offline (30), conflict (35), P2P (45) and integrated (15): 150 runs, none failed or rerun;
  - in the emulated lab (DL-077: three cloud and three client containers with 3 CPUs each, the lab's 3.3 ms round trip), on an otherwise idle host;
  - at commit `019682d`, the tree of `main` at `8528bc6`, the same in every run's `meta.json`.

  The earlier raw runs of these sweeps were set aside, not mixed in. Every summary under `results/summary/` for these sweeps was regenerated: `presence/`, `presence-phase1/`, `offline/`, `conflict/`, `p2p-lab/` (new), and `integrated/`, `integrated-directory/`, `integrated-p2p/`, `integrated-offline/`, `integrated-claims/` (new). The report (Sections 9 and 10) and the workstream documents now quote these runs.
- **Same as before, within noise:** presence (DL-086), offline operation (DL-087) and claims (DL-090). The differences are small:
  - presence failover 0.7 s (± 0.3) against 0.5 s, still close to Phase 1's 0.5–0.67 s;
  - 567 offline episodes against 571, all reconciled, with 323 replays refused against 356; every refusal was still the planner's re-plan cap;
  - 7,463 `Reconciling` pairs against 7,650, with the same split: 65% by the owner, 32% at expiry, 3% by a release.
- **P2P in the lab (new; report Section 10.2).**
  - No duplicates or hop-limit breaches in about 609,000 updates.
  - Direct fan-out delivered to every follower.
  - Gossip `f = 3, h = 3` delivered 96% with 12 processes and 83% with 24, at about 2 copies per delivery.
  - **Finding.** With 30 zones and 40 users per process, a process follows about 22 zones, so every zone is followed by most processes, and gossip's forwards mostly reach processes that already have the update. At these zone sizes direct fan-out is complete, and cheaper than every gossip setting of similar reach (only `f = 2, h = 2` sends fewer bytes, reaching 60%). Gossip bounds the origin's sends, which pays only in zones of many more processes, as the loopback sweep shows. Decision 6 keeps gossip as the default, since zones in a real deployment are not bounded by six machines. `p2p.strategy = "direct"` is the better setting for zones of a dozen processes.
  - Offline peers: all held updates delivered with direct fan-out; 456 of 91,993 dropped at `R = 32` with gossip.
- **Integrated (new; report Section 10.5).** 200, 500 and 1,000 ops/s with every Phase 2 workload at once and the coordinator silenced for 10 s:
  - failover 0.6–0.7 s, no false suspicions in 15 runs;
  - p99 back to its level before the silence afterwards;
  - every one of about 65,000 presence entries applied by all three nodes with the same outcome;
  - all 36 offline episodes reconciled.
- **Two effects explained, not bugs:**
  - **Offline reads miss more in the integrated runs** (29–71% answered from the cache, against 97–98% in the offline sweep). The misses are discovery queries: the cache does not hold the directory, by design, and the offline sweep runs no presence. The answered shares are consistent with the workload's share of reads that are not discovery queries (33%, 56%, 71%), so the misses are essentially discovery queries. The `offline_read` event does not name the query, so this is inferred from the rates, and the code (`Cache::answer` in `crates/client/src/offline.rs` has no case for presence queries).
  - **Peers drop held updates at 1,000 ops/s** (79% of those held). All but 1,915 (0.4%, expired) are the retention limit `R = 32`, which bounds what one peer holds for one addressee: at 1,000 ops/s a peer has far more than 32 updates for a process within its 10 s absence; at 200 ops/s, rarely (0.2% dropped). The oldest are dropped and counted, as designed. Committed state comes back through the catch-up, not the peers.
- **Demo.** The whole demo, steps 1–9, ran against the emulated lab on the same code and exited cleanly; transcript `results/summary/demo/phase2-demo-lab.log`. In step 7, 44 KB went between the two peers and none to the cloud. In step 8, three processes offline for 15 s replayed 48–68 writes each and reconciled in 0.5–2.4 s. In step 9 the first online claim was granted and the second refused, the offline claim entered `Reconciling`, and the owner resolved it 2 s later.

## DL-093. A web UI for the live demo that only watches and drives

- Date: 2026-12-05. Status: agreed (A). Spec p. 7 ("a simple desktop or web frontend is sufficient"; a framework "must not hide the core mechanisms") and the required demonstration scenarios (p. 6).
- Problem: `experiments/demo.sh` runs every scenario, but in a terminal a failover, a rejoin through SYNCING, a direct P2P exchange or a `Reconciling` pair is hard for an audience to follow.
- Decision: a web page served by `experiments/ui/server.py` (Python standard library) with plain HTML/JS (no packages, no internet). It is a window on the system, not part of it:
  - it reads the nodes with `rm-ctl status`, every 0.5 s, and every 0.1 s while a node is silenced, catching up or unreachable, so a rejoin's few hundred milliseconds of SYNCING are seen (as `demo_helper.py recovery` does);
  - its buttons send the same commands as `demo.sh`: `rm-ctl` (silence, load knob, find, directory), `rm-loadgen` (burst, users in the directory, an offline client, `p2p-demo`, `conflict`) and `demo_helper.py` (start, stop, base load, automatic injection);
  - every mechanism stays in the Rust system; the page only draws what the system reports.
- The animated steps need structured events, not prose: with `RM_UI_EVENTS` set, `rm-loadgen p2p-demo` and `conflict` print one `@ui {json}` line per narrated moment (`loadgen::ui_event`). Without the variable nothing changes. The offline tab reads the offline client's own event log.
- Modes: `--local` and `--machines` start the cluster through `demo_helper.py`, as `demo.sh` does; `--attach --config` uses a cluster started on each lab machine with `lab_run.py demo` (no ssh, DL-076). In every mode the interactive steps run on the presenting computer as client machine 9, so they work in the lab without ssh.
- Alternatives: a terminal UI (safe, but no clearer than `demo.sh`); a dashboard framework (Grafana and the like: heavy to set up, and it would hide how the data is obtained).
- `demo.sh` stays the fallback. Checked end to end on one machine: all nine scenarios driven from the page, including the coordinator's failover and the rejoin through SYNCING, the P2P exchange with 0 bytes through the cloud, an offline episode with its reconciliation, and the conflicting claim through `Reconciling`.

