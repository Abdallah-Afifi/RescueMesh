# Phase 2 plan

Due: **Saturday 5 December 2026, 8:00 PM**. Written 28 November 2026, which leaves 7 days, half of what Phase 1 had.

Phase 2 is worth 30% of the course grade, the same as Phase 1. Within it, the demo counts for 10% and the design, report and analysis for 20%. The grading table puts the weight on the directory and discovery design, the peer protocol, the offline policy, the consistency choices and the analysis (p. 7). As in Phase 1, the report and the measurements are first-class work, planned from day 1.

## 1. What Phase 2 requires

Everything below is taken from `spec/RescueMesh_Term_Project_v2.pdf`; page numbers refer to it.

### 1.1 Deliverables listed for Phase 2 (p. 5)

1. The replicated Discovery/Presence Service.
2. Direct P2P communication between peers after discovery.
3. Incident and resource dissemination with duplicate suppression and bounded forwarding.
4. Client disconnection and reconnection, with a documented best-effort offline policy.
5. Lease and reservation handling, with conflict detection and reconciliation demonstrated.
6. Phase 2 integrated with the Phase 1 cloud, so the final system works end to end.

### 1.2 Requirements from the rest of the description that apply to Phase 2

**Discovery and presence (pp. 2, 4)**
- On startup each client registers and publishes a presence record: user ID, role, logical zone, endpoint and capabilities (p. 2).
- Presence is kept alive by a lease or heartbeat refresh (p. 4).
- Queries: who is online, who is in a given zone, who provides a required capability (p. 4).
- The directory is replicated and must be kept consistent across the three cloud peers (p. 4).
- The design must say explicitly what happens on each of these (p. 4):
  - delayed heartbeats;
  - expired registrations;
  - duplicate registrations;
  - server failure;
  - state reconstruction;
  - a user moving between zones.

**P2P operation (pp. 3–4)**
- After discovery, peers talk directly. The cloud stays out of the data path while both peers are reachable, except where shared state needs coordination (p. 3, steps 4–5).
- Peers exchange incident summaries, acknowledgments, resource offers and assignment updates (p. 3).
- A peer can subscribe to incident updates for one or more zones (p. 4).
- Dissemination has duplicate suppression and a bounded forwarding policy, so there are no broadcast storms (p. 4).
- This part is expected to deal with partial connectivity, message delay, duplicate messages and peer failure (p. 4).

**Offline operation (pp. 3–4)**
- Clients may go offline. Selected updates are logged locally and reconciled on reconnection under a documented best-effort policy (p. 3, step 6).
- Another peer may keep a pending update for an offline peer. We must define the retention limits and what happens when the update becomes obsolete (p. 4).
- If an incident or resource owner is offline, other clients may only do what our consistency model permits. Any speculative action is labelled and reconciled on reconnection (p. 4).

**Leases, claims and conflicts (pp. 3–4)**
- Resources and response tasks can be claimed through a time-limited lease or reservation (p. 3).
- The design must handle two disconnected or delayed clients that both believe they have claimed the same resource. The mechanism is our choice, but the choice and its limits must be justified (p. 3).
- A conflict that cannot be resolved safely and automatically moves the item to a clearly visible reconciliation state, never to silently contradictory state (p. 3).
- The demo must show at least one deliberate conflict being detected and resolved or safely surfaced (p. 4).

**Demo scenarios (p. 5)**

The four new scenarios, plus the five Phase 1 scenarios running on the integrated system:

| Scenario | What must be shown |
|---|---|
| Peer discovery | Many simulated users register; queries by zone and capability; the directory is consistent on all three cloud peers. |
| Direct P2P exchange | Two or more clients exchange incident or resource updates without the cloud carrying the peer payload. |
| Offline peer | A client disconnects, updates are made elsewhere, it reconnects, and our best-effort synchronization is visible. |
| Conflicting claim | Two clients try to reserve the same resource or task under delay or disconnection; our conflict policy is visible. |
| Normal operation, load imbalance, server failure, server recovery, scale and stress | As in Phase 1, now with discovery, P2P and offline traffic running. |

**Measurements (p. 5)**
- Discovery query latency and presence-table convergence.
- P2P delivery latency, duplicate-message rate and forwarding overhead.
- Offline reconciliation delay, and the number and type of conflicts observed.
- CPU, memory, network and queue behaviour where they bear on these choices.
- Tens of thousands of operations per configuration, collected automatically; screenshots are not results. The report must connect each measurement to a design decision.

**Report contents that Phase 2 adds or changes (p. 7)**
- The consistency model now covers incidents, discovery/presence, resources, leases and offline changes.
- The P2P protocol, the peer discovery flow, the bounded dissemination design and offline operation.
- The test plan with the required use cases, including failures and conflicts. The grading table asks for "detailed use cases".
- System architecture updated for peer endpoints; protocols and message formats for the new messages, with timeouts, retries and duplicate handling.
- Experimental methodology, raw data, plots, analysis and limitations for the new measurements.
- Design decisions changed during Phase 2.
- A contribution section for each member (the description says four; we are five).
- Which functions come from libraries and which protocols we wrote ourselves (p. 8).

### 1.3 Where Phase 1 leaves us

What we can build on:
- **Version-checked writes through the log.** A plan's read set is checked at the coordinator (I3, DL-057). Protocol Section 11 already plans lease and reservation grants as log entries with the same check.
- **Holds with expiry.** `ResourceOffer.holds` keeps `capacity == available + Σ holds`, and expiry is judged against the committed clients' clock, not any node's clock (DL-072). Claims can be holds.
- **Rejoin and recovery.** Anything we put in the replicated log is recovered by a rejoining node with no new protocol (protocol Section 9).
- **A visible reconciliation state.** `IncidentStatus::Reconciling` exists in `crates/proto` but nothing produces it yet.
- **Clients.** Each client machine runs K processes of M simulated users, with one connection to each node per process, shared by all its users (DL-018, DL-039).
- **Lab tooling.** `lab_run.py` runs sweeps and the demo on the lab machines without ssh (DL-076). The Docker emulated lab ran the Phase 1 sweeps (DL-077).

What is missing:
- No presence records, discovery operations or directory.
- No client listens for anything, so there is no peer endpoint and no peer message.
- No offline mode, outbox or catch-up read.
- No claim operation separate from planning, and no conflict state.

Phase 1 limits that now matter:
- A committed write copies the planning snapshot when a planning thread holds the old one, and the cost grows with state size (DL-072). Thousands of presence records must not join that copy.
- Plan time grows with the number of live resources (DL-075). Its "Phase 2 fix" is on the cut list, not the critical path.

### 1.4 Decisions to settle on day 1

Each has a recommendation. Owners record the final choice in the design log (DL-078 onward) by Sunday night.

1. **How directory writes are replicated** (A, C). Recommendation: register, refresh, move and deregister are ordinary writes on the Phase 1 path (claim, propose, commit), with a cheap branch in the planner.
   - Consistency on all three nodes, duplicate handling by `reqID` (I1) and recovery after rejoin then come from Phase 1 unchanged.
   - Cost: one write per user per refresh interval. 3,000 users refreshing every 10 s is 300 writes/s. Phase 1 saturated near 3,600 requests/s on one large machine (DL-075), and will saturate lower on 3-CPU containers. Measure it on Monday.
   - Fallback if it is too costly: the coordinator batches refreshes into one entry per heartbeat interval.
   - Rejected alternative: presence as soft state on each node, exchanged between nodes. It is cheaper, but the three tables differ, and the demo must show they agree.
2. **Presence expiry** (C). Recommendation: a registration expires at the request's timestamp plus the lease, with the timestamp clamped to the committed clock as in DL-072. Queries filter by time, like resource holds. All three nodes then give the same answer and no node's clock decides.
   - A delayed refresh that arrives after expiry acts as a new registration and is logged as such.
   - Expired records are pruned at fixed log positions, like incidents today.
3. **Duplicate registrations** (C). Recommendation: the directory key is the user's `ClientId`.
   - A registration from a newer incarnation replaces the old record.
   - One from an older incarnation is refused.
   - A repeat with the same `reqID` is a duplicate and returns the stored result (I1).
4. **Presence outside the planning snapshot** (A). Recommendation: keep the presence table out of the copy each commit may make. A decides how this fits the `Snapshot` and `StateMachine` API.
5. **Peer endpoints** (B). Recommendation: one peer listener per client process; a user's endpoint is the process address plus its `ClientId`. This matches DL-039 and keeps sockets per machine bounded.
6. **Dissemination** (B). Recommendation: zone subscriptions plus bounded gossip.
   - Each update carries an `UpdateId = (origin ClientId, origin seq)` and a hop limit `h`.
   - Each peer keeps a seen set with expiry and drops anything already seen.
   - On first receipt, a peer forwards to at most `f` subscribers of the zone (from its last discovery result) while hops remain.
   - Baseline behind the same switch: the origin sends directly to every subscriber, with no forwarding. The sweep compares the two, as Phase 1 compared MWBE with its baselines.
7. **What still goes through the cloud** (A, B). Recommendation: anything that changes shared state stays a committed write: reports, offers, updates, claims and presence. P2P carries summaries, acknowledgments, offers and assignment updates, as copies of committed results or as labelled speculative ones. Node byte counters must show the peer payload never reaches the nodes.
8. **Claims and conflicts** (D). Recommendation: claims are committed writes with the version check (protocol Section 11), built on holds.
   - Online: the first committed claim wins and the second gets an immediate refusal. No conflict state is needed.
   - Offline: a speculative claim carries the version its client last saw. On reconnection it is proposed. If the version changed and the resource can no longer satisfy both claims, the item moves to `Reconciling` with both claimants recorded.
   - An item leaves `Reconciling` when its owner decides or the claims expire.
9. **Offline policy** (E, D). Recommendation:
   - While offline, a client may report incidents (new IDs, so no conflict is possible), update its own resources (the owner is authoritative), read its cache, and claim others' resources or tasks only speculatively, labelled as such.
   - On reconnect, in order:
     1. replay the outbox to the cloud with the original `reqID`s, so a request that did reach the cloud is not applied twice;
     2. fetch the committed changes for its subscribed zones since the last `seq` it saw;
     3. receive pending updates from peers that held them.
   - Retention for pending updates: at most `R` per destination, and never past the item's TTL. An update is obsolete when a newer version of the same item exists or its TTL has passed; it is then dropped and counted.
10. **Versions on peer-side copies** (D, E, B). Recommendation: the cloud's `seq` stays the authority for committed state. Copies that peers change while offline carry a version vector over the clients that changed them, so two concurrent offline changes are detected as a conflict rather than one overwriting the other.
11. **Simulating disconnection** (E). Recommendation: an offline switch in the client middleware, for one user or a whole process, that drops all cloud and peer traffic both ways, as the node's silence switch does. It is driven by the load generator's schedule and, for the demo, by an operator command.

Questions for the instructor. The three Phase 1 questions (protocol Section 13) are still listed as open; ask them again if no answer came, together with:
- whether one peer endpoint per client process, shared by its simulated users, counts as "direct P2P communication";
- whether a software offline switch counts as client disconnection.

## 2. Work split

The split follows Phase 1: each person owns a module end to end, with its code, tests, demo scenario, measurements and report section. Workstreams stay close to what each person built in Phase 1, so nobody starts from an unfamiliar part of the code. Abdallah again takes about 30% as integration lead; each of the other four takes about 17–18%.

| | Owner | Workstream | Builds on (Phase 1) | Share |
|---|---|---|---|---|
| A | Abdallah Afifi | Cloud side of Phase 2: protocol types, directory replication, catch-up reads, integration, demo | replication, `proto`, `task.rs` | ~30% |
| B | Hanna Mostafa | Peer transport and bounded dissemination | transport, `link.rs`, failure detector | ~18% |
| C | Joudy El Gayar | Discovery and presence service | selection, request table, claims | ~17% |
| D | Youssef Badawy | Leases, reservations and conflicts | incident state, holds, planner | ~17% |
| E | Sara Faheem | Offline operation, workload and measurement | client middleware, loadgen, analysis | ~18% |

### A. Cloud side and integration — Abdallah

The critical path again: every other workstream needs A's protocol types on Sunday.

**Builds:**
- The shared types in `crates/proto`:
  - new `Op`, `Write`, `Query` and `OpResult` variants for presence, claims and catch-up;
  - `PROTOCOL_VERSION` 4;
  - config sections `[presence]`, `[p2p]`, `[offline]` and `[claims]`;
  - the new event kinds (Section 3).
- Directory writes through the log (decision 1): routing, the planner branch, and keeping presence out of the snapshot copy (decision 4).
- If decision 1 needs it: refresh batching at the coordinator.
- The catch-up read for reconnecting clients, `Query::ChangesSince { zones, after_seq, limit }`. It is answered from applied state, by ACTIVE nodes only (DL-077), and bounded in size.
- A `ChangesSince` limit: what the client does when the answer is truncated.
- `rm-ctl directory`: each node's directory digest and size at its applied `seq`, so the demo can show the three copies agree.
- The demo driver for scenarios 6–9 in `demo.sh`, and a small interactive client for the demo (register, query, subscribe, go offline, claim). It is built on E's middleware and B's peer layer.
- Integration, the Docker lab and the lab timetable (`lab_run.py`) for the new sweeps; report assembly and final editing.

**Demo scenarios:** peer discovery (with C), and the five Phase 1 scenarios on the integrated system.

**Measurements:**
- Presence-table convergence: from the commit of a registration to its application on all three nodes.
- Directory equality after a node is silenced during presence churn and rejoins.
- The commit-path cost of presence refreshes.
- A Phase 1 regression check: latency and failover with the Phase 2 workload running.

**Report sections:**
- System architecture and process/node model, updated with peer endpoints.
- The consistency model for presence, leases and offline changes, assembled from C, D and E.
- Design decisions that changed.
- Libraries against our own protocols, updated.

**Done when** the three nodes report the same directory digest at the same applied `seq` during churn and after any node is silenced and rejoins.

### B. Peer transport and dissemination — Hanna

**Builds** (new crate `crates/peer`):
- The peer listener per client process, connections between client processes, framing, and application-level acknowledgment with retransmission for direct messages, reusing the design of `link.rs`.
- The `PeerMsg` types: hello, subscribe, update, acknowledgment, pending delivery.
- Peer failure detection by timeout, and what a sender does when a peer stops answering.
- Zone subscriptions.
- Dissemination (decision 6): `UpdateId`, the seen set with expiry, the hop limit, fan-out `f`, and the direct fan-out baseline behind one switch.
- Pending updates for offline peers: hold, deliver on the peer's hello, drop when obsolete or over the limit `R`.
- Counters and events: sends, receipts (duplicate or not, hop count), forwards, pending held, delivered and dropped, peer bytes.

**Demo scenario:** direct P2P exchange, with the nodes' byte counters showing the payload never passed through them.

**Measurements:**
- P2P delivery latency.
- Delivery ratio.
- Duplicate-message rate.
- Forwarding overhead: messages sent per update delivered, against `f` and `h`, gossip against direct fan-out.
- Peer bytes against cloud bytes.

**Report sections:**
- The P2P protocol and message formats.
- The bounded dissemination design.
- Peer timeouts, retries and duplicate handling.

**Done when**, across the three client machines, an update reaches every online subscriber of its zone, no peer processes an update twice, nothing travels further than `h` hops, and the node counters show none of the payload.

### C. Discovery and presence — Joudy

**Builds** (new crate `crates/directory`, composed into the node's state machine by A):
- The presence record: user ID, incarnation, role, zone, endpoint, capabilities, registration time, expiry, version.
- The directory's apply rules for register, refresh, move and deregister, covering the six cases on p. 4. Decisions 2 and 3 settle delayed heartbeats, expired registrations and duplicate registrations. Server failure and state reconstruction come from the log. A zone move updates the zone index.
- Queries: online users, by zone, by capability, by zone and capability. They use indexes, not scans, and the answer size is capped.
- The client side, as a module in `crates/client` reviewed by E:
  - registration at startup;
  - a refresh timer well inside the lease;
  - re-registration after an expiry;
  - zone moves;
  - a discovery API with a short-lived local cache that the peer layer uses.

**Demo scenario:** peer discovery, with A.

**Measurements:**
- Discovery query latency against directory size and query rate.
- Expiry accuracy: time from the last refresh to removal from all three nodes.
- Stale answers: how often a query returns a user that has already left or expired.

**Report sections:**
- The directory and discovery design, with one subsection for each of the six cases on p. 4.
- The peer discovery flow.

**Done when** each of the six cases has a test, and thousands of registered users can be queried by zone and capability with the same answer from every node.

### D. Leases, reservations and conflicts — Youssef

**Builds** (`crates/incident`):
- The claim operations: claim units of a resource for a lease, renew, release, and claim a response task on an incident. They are built on holds, so `capacity == available + Σ holds` always holds, and leases expire by the committed clock.
- The conflict policy (decision 8):
  - first committed claim wins online, with an immediate refusal for the second;
  - speculative claims carry the version their client saw;
  - on reconnection a speculative claim either commits or moves the item to `Reconciling`.
- `Reconciling` for resources and tasks. It is visible in queries and in peer updates, and records both claimants.
- How an item leaves `Reconciling`: an owner decision or the claims' expiry.
- Deterministic tests for two claims under every ordering: both online, one delayed, one offline, both offline.
- If time allows: the DL-075 fix, keeping the grouping of resources by kind and zone inside the snapshot (on the cut list).

**Demo scenario:** conflicting claim, with one of the two clients offline.

**Measurements:**
- Conflicts by type: online race refused, speculative claim reconciled automatically, speculative claim moved to `Reconciling`.
- Claim latency.
- Time spent in `Reconciling`.
- Stale-version rejections under claim contention.

**Report sections:**
- The lease and reservation design.
- Conflict detection and resolution, with the justification and limits the description asks for (p. 3).
- The consistency model for resources and leases.

**Done when** no interleaving of two claims (online, delayed or offline) over-commits a resource, and every conflict that is not resolved automatically ends visible in `Reconciling`.

### E. Offline operation, workload and measurement — Sara

**Builds:**
- The offline switch in the client middleware (decision 11).
- The outbox: updates made while offline, labelled speculative where decision 9 says so.
- Reconnection (decision 9): replay with the original `reqID`s, catch-up through `ChangesSince`, pending updates from B's layer, and a merge into the local cache using version vectors (decision 10). Logs a `reconciled` event with what changed.
- The Phase 2 workload in `rm-loadgen`, seeded and repeatable:
  - presence churn: joins, leaves, zone moves;
  - discovery queries;
  - zone subscriptions and P2P traffic;
  - offline cycles with a chosen duration distribution;
  - deliberate conflicts at a chosen rate.
- The Phase 2 sweep files, and the analysis in `analysis/analyze.py` for every metric in Section 1.2.

**Demo scenarios:** offline peer; scale and stress on the integrated system.

**Measurements:**
- Reconciliation delay against offline duration and update rate.
- Pending updates delivered, obsolete and dropped.
- Owns the pipeline that produces everyone's numbers, as in Phase 1.

**Report sections:**
- The offline policy.
- The client parallelization model, updated for peer endpoints.
- The test plan and use cases.
- The experimental methodology, raw data, plots and their interpretation.

**Done when** one command runs the Phase 2 sweeps in the Docker lab and produces every Phase 2 plot from raw logs, and an offline client always converges to the cloud's state for its zones after it reconnects.

### Shared by everyone

- Your own design-log entries, each time you decide or change something in your module.
- Unit tests for your module.
- Your contribution section for the Phase 2 report.
- Being able to explain the whole architecture at the demo, including the parts built in Phase 1.

## 3. Interfaces to agree on day 1

A owns this list, merges the types into `crates/proto` by Sunday night, and records each decision in the design log.

| Interface | Between | Content |
|---|---|---|
| Presence types and operations | C → A, E | `PresenceRecord`; register, refresh, move, deregister; queries by zone, capability, online |
| Claim operations and results | D → A, E | claim, renew, release, claim task; speculative flag and seen version; claimed, refused, reconciling |
| Catch-up read | A → E | `ChangesSince { zones, after_seq, limit }` → committed items and the `seq` they are current to |
| Peer messages | B → C, D, E | `PeerMsg` enum; `UpdateId`; hop limit; what an update carries |
| Versions on peer copies | D, E, B | cloud `seq` plus a version vector for offline changes |
| Offline switch | E → B | one flag per user or process that the middleware and the peer layer both obey |
| Event log schema additions | everyone → E | `presence_register`, `presence_expire`, `presence_move`, `discovery_query`, `p2p_send`, `p2p_recv`, `p2p_forward`, `pending_held`, `pending_dropped`, `offline_start`, `offline_end`, `reconciled`, `claim`, `conflict` |
| Config | everyone | `[presence]` lease and refresh; `[p2p]` `f`, `h`, seen-set expiry, `R`; `[offline]`; `[claims]` |

Workspace additions:

```
crates/
  proto/       new ops, writes, queries, results, config, events   (A)
  directory/   presence table, indexes, apply rules, queries        (C)
  incident/    claims, leases, Reconciling                          (D)
  peer/        peer listener, PeerMsg, gossip, pending updates      (B)
  client/      offline switch, outbox, reconnection                 (E)
               presence registration and discovery API              (C)
  loadgen/     Phase 2 workload; demo client                        (E, A)
  ctl/         rm-ctl directory                                     (A)
analysis/      Phase 2 metrics and plots                            (E)
experiments/   Phase 2 sweeps, demo scenarios 6-9                   (E, A)
```

## 4. Schedule

| Dates | Milestone | Exit criterion |
|---|---|---|
| Sat 28 – Sun 29 Nov | **M0: contracts** | Section 1.4 decided and in the design log; Section 3 types merged into `crates/proto`; each owner's skeleton builds on `main`; instructor asked. |
| Mon 30 Nov – Tue 1 Dec | **M1: modules** | Each module works alone with tests. The directory commits through the log on three local nodes, and the cost of refreshes is measured (decision 1). Two load-generator processes gossip on localhost. Claim and conflict tests pass in `crates/incident`. The offline switch and outbox work against `rm-stub`. The analysis reads the new events. |
| Wed 2 Dec | **M2: integration** | End to end in the Docker lab. All nine demo scenarios run at least once, the Phase 1 five included. **Feature freeze Wednesday night**; after that, bug fixes only. |
| Thu 3 – Fri 4 Dec (morning) | **M3: experiments** | Phase 2 sweeps at 5 seeds in the Docker lab, overnight Thursday at the latest. A confirmation run and demo rehearsal in the real lab if it is available. |
| Fri 4 – Sat 5 Dec | **M4: report and demo** | Report assembled from the owners' sections; demo rehearsed end to end; submit by 8 PM Saturday. |

Draft the design parts of your report section during M1, while the decisions are fresh, and the results parts during M3.

### Planned sweeps

The Phase 1 sweeps took about 7 hours at 5 seeds (DL-076). The Phase 2 sweeps must fit in one night, about 8 hours, so E sizes them on Wednesday from the smoke run.

| Sweep | Varies | Reports | Owner |
|---|---|---|---|
| `discovery.toml` | registered users, query rate, refresh interval | query latency, presence convergence, refresh cost, expiry accuracy | C, A |
| `p2p.toml` | subscribers per zone, `f`, `h`, gossip against direct fan-out | delivery latency and ratio, duplicate rate, forwarding overhead, peer against cloud bytes | B |
| `offline.toml` | offline duration, update rate while offline | reconciliation delay, pending delivered, obsolete and dropped | E |
| `conflict.toml` | claim contention, share of offline claimants | conflicts by type, time in `Reconciling`, claim latency | D |
| `integrated.toml` | Phase 1 load levels with the Phase 2 workload, one injected silence | latency, failover, directory equality after rejoin | A |

If the schedule slips, cut in this order:
1. Refresh batching (keep one write per refresh) and the DL-075 snapshot grouping.
2. Pending updates held by third peers. Keep catch-up from the cloud on reconnect, and document "no peer retention" as the policy.
3. The interactive demo client: drive the scenarios with `rm-loadgen`, `rm-ctl` and the event logs instead.
4. Version vectors: fall back to per-origin counters, and state the cases this misses in the limitations.

Do not cut directory consistency across the three nodes, direct P2P without the cloud carrying the payload, offline and reconnect, the deliberate conflict with a visible `Reconciling` state, or the measurements; each is a demo scenario or a graded measurement.

## 5. Risks

- **Seven days, not fifteen.** There is no slack for a module that arrives late. Mitigation: types frozen on Sunday; each workstream merges something to `main` every day from Monday, behind a config switch if it is unfinished; reviews happen the same day.
- **Late merges.** In Phase 1, workstreams B and D reached `main` on 1–2 November, and their review fixes took the last two days before the deadline. This phase has no such two days. Mitigation: the daily merges above, and A integrates continuously instead of at the end.
- **Presence refreshes on the commit path.** They may take a large share of the capacity measured in Phase 1. Mitigation: measure on Monday (M1), with batching ready as the fallback.
- **Replicated state size.** Thousands of presence records added to state can slow every commit if they join the snapshot copy (DL-072). Mitigation: decision 4.
- **Client machines become the bottleneck.** Peer listeners, gossip and outboxes add client CPU and sockets. Mitigation: the load generator's sampler already logs client CPU, so we can show where the limit is.
- **Lab access.** The real lab has no ssh (DL-076) and was available too briefly for the Phase 1 sweeps (DL-077). Mitigation: sweeps in the Docker lab; book the real lab for the demo rehearsal now; A adds the new roles and sweeps to `lab_run.py` by Wednesday.
- **The demo shows little by itself.** P2P delivery, offline catch-up and conflicts do not appear on a throughput graph. Mitigation: `rm-ctl directory`, the interactive demo client, and event timelines from the analysis, ready by M2.
- **One person knowing a module.** Same review ring as Phase 1: A reviews B, B reviews C, C reviews D, D reviews E, and E reviews A. Every merge needs that review.
