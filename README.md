# RescueMesh

Term project for CSCE 4411 (Fall 2026, Prof. Amr El-Kadi): a simulated smart-campus emergency-response system built as a three-node peer cloud plus peer-to-peer clients, written in Rust. It is an educational system and is not for real emergency use.

The project is graded on distributed-systems design, measurement and documentation: election, load balancing, fault tolerance, replicated state, discovery, and offline reconciliation.

## Status

| Phase | Due | State |
|---|---|---|
| 0. Election algorithms survey | 4 Oct 2026 | Submitted. Revised after review (version 2). |
| 1. Cloud processing, load balancing, fault tolerance | 4 Nov 2026, 8 PM | Implemented and integrated in `rm-node`; reviewed and fixed before deployment (design log DL-066 to DL-073). Next: runs on the six machines, see `docs/deployment.md`. |
| 2. Discovery, P2P, offline reconciliation | 5 Dec 2026, 8 PM | All five workstreams built, integrated and measured in the emulated lab; report in `docs/phase2/104_phase2_report.pdf`, final measurements in DL-092 (plan: `docs/phase2-plan.md`). Built: the replicated directory (C), the catch-up read, `rm-ctl directory`/`find`, the presence workload and sweep (A), offline operation with outbox replay, catch-up and conflict detection (E, completed in integration: DL-087). Peer layer (B): `crates/peer`, run by `rm-loadgen --p2p`, demo step 7 (DL-088, DL-091). Claims and leases on resources and tasks, with speculative offline claims and a visible `Reconciling` state (D, integrated: DL-089, DL-090). |

## Where things are

| Path | What it is |
|---|---|
| `docs/spec/RescueMesh_Term_Project_v2.pdf` | The project description from the instructor. |
| `docs/protocol-v2.md` | The cloud protocol we implement in Phase 1. Start here. |
| `config/` | Run configuration: `cluster.example.toml` for the six machines, `local.toml` for one machine. |
| `docs/deployment.md` | Setting up and running the six machines, the demo and the experiments. |
| `experiments/ui/` | The demo UI: a web page with a tab and buttons per required scenario (`python3 experiments/ui/server.py --local`, then http://127.0.0.1:8088). See its README. |
| `docs/phase1-plan.md` | Phase 1 requirements, who owns what, interfaces, schedule. |
| `docs/phase2-plan.md` | Phase 2 requirements, decisions to settle, who owns what, interfaces, schedule. |
| `docs/phase2/` | The Phase 2 report, `104_phase2_report.pdf` (source `.md`, Word `.docx`, figures and build), and the drafts by workstream it grew from. |
| `docs/workstream-d-phase2.md` | Claims, leases and conflicts: operations, policy, `Reconciling`, consistency model, measurements (D). |
| `docs/workstream-b-phase2.md` | Peer transport and bounded dissemination: design, configuration, events, results (B). |
| `docs/workstream-e-phase2.md` | Offline operation: link states, outbox, reconnection, policy, measurements (E). |
| `docs/design-log.md` | Every design decision, the alternatives, and the reason. Add an entry whenever a decision is made or changed. |
| `docs/phase0/104_survey_v1_submitted.pdf` | The survey exactly as submitted. Do not edit. |
| `docs/phase0/104_survey_v2.docx` | The corrected survey, for reuse in the Phase 1 and final reports. |
| `docs/phase0/survey-errata.md` | What changed between the two survey versions, with sources. |
| `docs/phase0/figures/` | The request-flow figure used in the survey and the script that draws it. |

## Building

Install Rust with [rustup](https://rustup.rs). The compiler version is pinned in `rust-toolchain.toml`, and rustup installs it on first use.

```sh
cargo test --workspace                                  # all tests
cargo clippy --workspace --all-targets -- -D warnings   # lint, as CI does
cargo run -p node -- --config config/local.toml --id 1  # one cloud node
```

| Crate | Owner | Purpose |
|---|---|---|
| `crates/proto` | shared | Types, messages, traits, config, event schema. Changes need a design-log entry. |
| `crates/replication` | A | Replicated log, coordinator election, view, rejoin, fault injection. Fully tested (see design log DL-037). |
| `crates/incident` | D | Incident service: data model, deterministic planner (priority, Hungarian assignment, responder list, route), replicated state (DL-020, DL-056 to DL-063, DL-071, DL-072); Phase 2 claims, leases and `Reconciling` (DL-089, DL-090) |
| `crates/directory` | C | Phase 2 Discovery/Presence Service: the replicated directory, its rules and indexes, the client agent (DL-078 to DL-081, DL-085). |
| `crates/selection` | C | Executor selection: MWBE score, baseline policies, request table, claims, load knob (see design log DL-038). |
| `crates/node` | A–D | Core task `NodeTask` (replication + selection + planning pool, DL-052); runtime, transport, heartbeats and φ-accrual failure detector (B, DL-053–055, `docs/workstream-b.md`); the planning pool (D, DL-060); the cloud node binary `rm-node` |
| `crates/client` | E | Client middleware library: multicast, retries, RTT probes, event-log writer, `testkit` stand-in cloud |
| `crates/loadgen` | E | Workload generator and frontend `rm-loadgen`; stand-in cloud `rm-stub` |
| `analysis/` | E | `analyze.py`: logs to tables and plots |
| `experiments/` | E | `run_sweep.py`: configurations x seeds on the six machines |
| `crates/peer` | B | Phase 2 peer layer: peer listener per client process, acknowledged streams, failure detection, zone subscriptions, bounded gossip and direct fan-out, pending updates for offline peers; `rm-peer-bench` (DL-088) |
| `crates/ctl` | A, B | Operator tool `rm-ctl` (status, targeted silence, load knob; Phase 2: `directory`, `find`) |

## Working agreements

These come from the project description.

- Keep the design log current. Decisions that changed, with reasons, are part of the final report.
- Keep a clear commit history; every member should be able to explain the whole architecture.
- Define message formats, timeouts, retry policy and state ownership in `docs/protocol-v2.md` before implementing them.
- Build the workload generator and the fault-injection control before the features they test.
- State in the report which functions come from libraries and which protocols we wrote ourselves.

## Team

Hanna Mostafa, Joudy El Gayar, Youssef Badawy, Sara Faheem, Abdallah Afifi.
