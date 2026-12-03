//! Operator tool (workstream A; transport by workstream B): cluster status
//! and targeted fault injection (`docs/protocol-v2.md` Section 8).
//!
//! Talks to a node's normal TCP port with the `RMO1` preamble and one text
//! command per line (`node::net`):
//!
//! ```sh
//! rm-ctl --config config/local.toml status
//! rm-ctl --config config/local.toml silence coordinator --duration-ms 10000
//! rm-ctl --config config/local.toml silence 2 --duration-ms 5000
//! rm-ctl --config config/local.toml silence rank1
//! rm-ctl --config config/local.toml load 2 --threads 8 --duration-ms 30000
//! rm-ctl --config config/local.toml load 2 --threads 0
//! rm-ctl --config config/local.toml directory
//! rm-ctl --config config/local.toml find --zone 5 --capability medic
//! ```
//!
//! `directory` asks every node for its directory digest and says whether
//! the copies agree (Phase 2, DL-083): at the same applied position if the
//! nodes reach one within `--tries` polls, otherwise at the latest digest
//! checkpoint they all recorded, which is how the comparison works while
//! presence refreshes keep the log moving.
//!
//! `silence` goes to the current coordinator, found with `status`, which
//! commits it as an `INJECT` entry or says why it declines; if it cannot be
//! reached, any other node accepts it and forwards it. `--via N` picks the
//! node. `load` goes to the named node itself: it burns
//! CPU inside that node's process for the load-imbalance demo (DL-067). The
//! exit status is 0 only if a node accepted.

use clap::{Parser, Subcommand};
use proto::NodeId;
use proto::config::Config;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

#[derive(Parser)]
#[command(about = "RescueMesh operator tool")]
struct Args {
    #[arg(long)]
    config: PathBuf,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Show each node's role, view, epoch and commit position.
    Status,
    /// Silence a node: a node id, "coordinator" or "rank1".
    Silence {
        target: String,
        #[arg(long, default_value_t = 10_000)]
        duration_ms: u64,
        /// Send the command to this node instead of the first that answers.
        #[arg(long)]
        via: Option<u8>,
    },
    /// Raise one node's CPU load artificially (load-imbalance demo).
    Load {
        /// Node id: 1, 2 or 3.
        node: u8,
        /// Burner threads; 0 stops the load. Capped at the node's cores
        /// minus one. On a machine with many cores, use enough threads to
        /// move its CPU share noticeably (about 8 or more).
        #[arg(long)]
        threads: usize,
        /// Busy share of each burner thread, in thousandths (capped at 900).
        #[arg(long, default_value_t = 900)]
        duty: u16,
        /// Stop after this many milliseconds; 0 runs until stopped.
        #[arg(long, default_value_t = 0)]
        duration_ms: u64,
    },
    /// Ask every node who is online in a zone, with a capability, or both,
    /// and whether their answers agree (the peer-discovery demo).
    Find {
        #[arg(long)]
        zone: Option<u16>,
        /// medic, technician, security_officer, vehicle, generator,
        /// first_aid_kit or volunteer.
        #[arg(long)]
        capability: Option<String>,
    },
    /// Check that the three copies of the presence directory agree.
    Directory {
        /// Polls, 200 ms apart, looking for all nodes at one applied
        /// position before falling back to the checkpoints.
        #[arg(long, default_value_t = 5)]
        tries: u32,
    },
}

/// `(applied, matched, users)` from one node's answer to `find`.
fn find_answer(line: &str) -> Option<(u64, u64, Vec<String>)> {
    let v: serde_json::Value = serde_json::from_str(line).ok()?;
    let users = v
        .get("users")?
        .as_array()?
        .iter()
        .filter_map(|u| Some(u.get("user")?.as_str()?.to_owned()))
        .collect();
    Some((
        v.get("applied")?.as_u64()?,
        v.get("matched")?.as_u64()?,
        users,
    ))
}

/// One node's answer to `directory`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Digest {
    node: u8,
    status: String,
    applied: u64,
    records: u64,
    online: u64,
    hash: String,
    checkpoints: Vec<(u64, String)>,
}

fn parse_digest(line: &str) -> Result<Digest, String> {
    let v: serde_json::Value =
        serde_json::from_str(line).map_err(|_| format!("not a digest: {line}"))?;
    let u = |k: &str| v.get(k).and_then(serde_json::Value::as_u64);
    let s = |k: &str| v.get(k).and_then(serde_json::Value::as_str);
    let checkpoints = v
        .get("checkpoints")
        .and_then(serde_json::Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|c| Some((c.get(0)?.as_u64()?, c.get(1)?.as_str()?.to_owned())))
                .collect()
        })
        .unwrap_or_default();
    Ok(Digest {
        node: u("node")
            .and_then(|n| u8::try_from(n).ok())
            .ok_or("no node")?,
        status: s("status").unwrap_or("?").to_owned(),
        applied: u("applied").ok_or("no applied")?,
        records: u("records").unwrap_or(0),
        online: u("online").unwrap_or(0),
        hash: s("hash").ok_or("no hash")?.to_owned(),
        checkpoints,
    })
}

/// How the copies compare.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Verdict {
    /// Same hash at log position `at`; `live` if it is every node's current
    /// position, otherwise a checkpoint.
    Agree { at: u64, live: bool, nodes: usize },
    /// Different hashes at the same position.
    Differ { at: u64, live: bool },
    /// Fewer than two answers, or no position they all have.
    Unknown(String),
}

fn compare(ds: &[Digest]) -> Verdict {
    if ds.len() < 2 {
        return Verdict::Unknown(format!("{} node(s) answered", ds.len()));
    }
    let same = |pairs: Vec<&String>| pairs.windows(2).all(|w| w[0] == w[1]);
    if ds.iter().all(|d| d.applied == ds[0].applied) {
        let at = ds[0].applied;
        return if same(ds.iter().map(|d| &d.hash).collect()) {
            Verdict::Agree {
                at,
                live: true,
                nodes: ds.len(),
            }
        } else {
            Verdict::Differ { at, live: true }
        };
    }
    // The latest checkpoint every node has.
    let common = ds[0]
        .checkpoints
        .iter()
        .rev()
        .map(|c| c.0)
        .find(|&at| ds.iter().all(|d| d.checkpoints.iter().any(|c| c.0 == at)));
    let Some(at) = common else {
        return Verdict::Unknown("the nodes are at different positions and share no checkpoint yet (one every 1,024 entries)".into());
    };
    let hashes: Vec<&String> = ds
        .iter()
        .filter_map(|d| d.checkpoints.iter().find(|c| c.0 == at).map(|c| &c.1))
        .collect();
    if same(hashes) {
        Verdict::Agree {
            at,
            live: false,
            nodes: ds.len(),
        }
    } else {
        Verdict::Differ { at, live: false }
    }
}

/// Every node's digest, printed as it arrives; the nodes that answered.
fn poll_digests(cfg: &Config, print: bool) -> Vec<Digest> {
    let mut out = Vec::new();
    for id in NodeId::ALL {
        match ask(cfg, id, "directory") {
            Ok(line) => {
                if print {
                    println!("{line}");
                }
                match parse_digest(&line) {
                    Ok(d) => out.push(d),
                    Err(e) => eprintln!("{id}: {e}"),
                }
            }
            Err(e) => {
                if print {
                    println!(
                        "{{\"node\":{},\"error\":\"{}\"}}",
                        id.0,
                        e.replace('"', "'")
                    );
                }
            }
        }
    }
    out
}

/// Sends one command line to `node` and returns its one-line answer.
fn ask(cfg: &Config, node: NodeId, line: &str) -> Result<String, String> {
    let n = cfg
        .node(node)
        .ok_or_else(|| format!("{node} is not in the config"))?;
    let addr = (n.host.as_str(), n.port)
        .to_socket_addrs()
        .map_err(|e| e.to_string())?
        .next()
        .ok_or_else(|| format!("{}:{} did not resolve", n.host, n.port))?;
    let mut s =
        TcpStream::connect_timeout(&addr, Duration::from_secs(2)).map_err(|e| e.to_string())?;
    s.set_read_timeout(Some(Duration::from_secs(4)))
        .map_err(|e| e.to_string())?;
    s.write_all(b"RMO1").map_err(|e| e.to_string())?;
    writeln!(s, "{line}").map_err(|e| e.to_string())?;
    let mut out = String::new();
    BufReader::new(s)
        .read_line(&mut out)
        .map_err(|e| e.to_string())?;
    if out.is_empty() {
        return Err("connection closed without an answer".into());
    }
    Ok(out.trim().to_owned())
}

/// The coordinator named by the first node that answers `status`.
fn coordinator(cfg: &Config) -> Option<NodeId> {
    NodeId::ALL.iter().find_map(|&id| {
        let s = ask(cfg, id, "status").ok()?;
        let rest = &s[s.find("\"coordinator\":")? + "\"coordinator\":".len()..];
        let end = rest.find([',', '}'])?;
        let n: u8 = rest[..end].trim().parse().ok()?;
        Some(NodeId(n)).filter(|n| n.is_valid())
    })
}

fn valid_target(t: &str) -> bool {
    matches!(t, "coordinator" | "rank1" | "1" | "2" | "3")
}

fn main() -> ExitCode {
    let args = Args::parse();
    let cfg = match Config::load(&args.config) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::FAILURE;
        }
    };
    match args.cmd {
        Cmd::Status => {
            let mut any = false;
            for id in NodeId::ALL {
                match ask(&cfg, id, "status") {
                    Ok(s) => {
                        any = true;
                        println!("{s}");
                    }
                    Err(e) => println!(
                        "{{\"node\":{},\"error\":\"{}\"}}",
                        id.0,
                        e.replace('"', "'")
                    ),
                }
            }
            if any {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Cmd::Silence {
            target,
            duration_ms,
            via,
        } => {
            if duration_ms == 0 || duration_ms > 20_000 {
                eprintln!("duration must be 1..=20000 ms");
                return ExitCode::FAILURE;
            }
            if !valid_target(&target) {
                eprintln!("target must be 1, 2, 3, coordinator or rank1");
                return ExitCode::FAILURE;
            }
            let line = format!("silence {target} {duration_ms}");
            // Ask the coordinator first: it decides at once and says why if
            // it declines, while a follower only forwards the request.
            let order: Vec<NodeId> = match via {
                Some(v) => vec![NodeId(v)],
                None => {
                    let mut order = NodeId::ALL.to_vec();
                    if let Some(c) = coordinator(&cfg) {
                        order.retain(|&n| n != c);
                        order.insert(0, c);
                    }
                    order
                }
            };
            for id in order {
                match ask(&cfg, id, &line) {
                    Ok(answer) if answer.starts_with("ok") => {
                        println!("{answer}");
                        return ExitCode::SUCCESS;
                    }
                    // The coordinator declined: asking another node would
                    // only forward the same request to it and hide the
                    // refusal behind that node's "ok".
                    Ok(answer)
                        if answer.contains("injection refused")
                            && !answer.contains("no coordinator") =>
                    {
                        eprintln!("{id}: {answer}");
                        return ExitCode::FAILURE;
                    }
                    Ok(answer) => eprintln!("{id}: {answer}"),
                    Err(e) => eprintln!("{id}: {e}"),
                }
            }
            ExitCode::FAILURE
        }
        Cmd::Find { zone, capability } => {
            let filter = match (zone, capability.as_deref()) {
                (None, None) => "online".to_owned(),
                (Some(z), None) => format!("zone {z}"),
                (None, Some(k)) => format!("cap {k}"),
                (Some(z), Some(k)) => format!("zone {z} cap {k}"),
            };
            // Every node judges expiry at the same moment: this one.
            let at_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_millis() as u64);
            let line = format!("find {filter} at {at_ms}");
            let mut answers = Vec::new();
            for id in NodeId::ALL {
                match ask(&cfg, id, &line) {
                    Ok(a) if a.starts_with('{') => {
                        println!("{a}");
                        answers.push(find_answer(&a));
                    }
                    // Report it and ask the others anyway.
                    Ok(a) => println!("{}", serde_json::json!({"node": id.0, "error": a})),
                    Err(e) => println!("{}", serde_json::json!({"node": id.0, "error": e})),
                }
            }
            let answers: Vec<_> = answers.into_iter().flatten().collect();
            if answers.len() < 2 {
                println!("unknown: {} node(s) answered", answers.len());
                return ExitCode::FAILURE;
            }
            if answers
                .iter()
                .all(|a| a.1 == answers[0].1 && a.2 == answers[0].2)
            {
                println!(
                    "agree: {} nodes give the same {} user(s)",
                    answers.len(),
                    answers[0].1
                );
                ExitCode::SUCCESS
            } else if answers.iter().all(|a| a.0 == answers[0].0) {
                println!("DIFFER at the same log position {}", answers[0].0);
                ExitCode::FAILURE
            } else {
                // Under churn the nodes may be a few entries apart; the
                // digest checkpoints compare them exactly (rm-ctl directory).
                println!(
                    "differ, but the nodes are at different log positions (try again, or rm-ctl directory)"
                );
                ExitCode::FAILURE
            }
        }
        Cmd::Directory { tries } => {
            let mut ds = Vec::new();
            for k in 0..tries.max(1) {
                if k > 0 {
                    std::thread::sleep(Duration::from_millis(200));
                }
                // Print only the last poll, so the output is one consistent set.
                ds = poll_digests(&cfg, false);
                if ds.len() >= 2 && ds.iter().all(|d| d.applied == ds[0].applied) {
                    break;
                }
            }
            for d in &ds {
                println!(
                    "{{\"node\":{},\"status\":\"{}\",\"applied\":{},\"records\":{},\"online\":{},\"hash\":\"{}\"}}",
                    d.node, d.status, d.applied, d.records, d.online, d.hash
                );
            }
            match compare(&ds) {
                Verdict::Agree { at, live, nodes } => {
                    println!(
                        "agree: {nodes} nodes hold the same directory at log position {at} ({})",
                        if live {
                            "their current position"
                        } else {
                            "checkpoint"
                        }
                    );
                    ExitCode::SUCCESS
                }
                Verdict::Differ { at, live } => {
                    println!(
                        "DIFFER: the directories differ at log position {at} ({})",
                        if live {
                            "current position"
                        } else {
                            "checkpoint"
                        }
                    );
                    ExitCode::FAILURE
                }
                Verdict::Unknown(why) => {
                    println!("unknown: {why}");
                    ExitCode::FAILURE
                }
            }
        }
        Cmd::Load {
            node,
            threads,
            duty,
            duration_ms,
        } => {
            let id = NodeId(node);
            if !id.is_valid() {
                eprintln!("node must be 1, 2 or 3");
                return ExitCode::FAILURE;
            }
            if duty > 1000 {
                eprintln!("duty must be 0..=1000 permille");
                return ExitCode::FAILURE;
            }
            match ask(&cfg, id, &format!("load {threads} {duty} {duration_ms}")) {
                Ok(answer) if answer.starts_with("ok") => {
                    println!("{answer}");
                    ExitCode::SUCCESS
                }
                Ok(answer) => {
                    eprintln!("{id}: {answer}");
                    ExitCode::FAILURE
                }
                Err(e) => {
                    eprintln!("{id}: {e}");
                    ExitCode::FAILURE
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(node: u8, applied: u64, hash: &str, cps: &[(u64, &str)]) -> Digest {
        Digest {
            node,
            status: "Active".into(),
            applied,
            records: 10,
            online: 9,
            hash: hash.into(),
            checkpoints: cps.iter().map(|&(s, h)| (s, h.to_owned())).collect(),
        }
    }

    #[test]
    fn a_node_answer_parses() {
        let line = r#"{"node":2,"status":"Active","silenced":false,"applied":4100,"records":12,"online":11,"hash":"00000000000000ab","checkpoints":[[1024,"0000000000000001"],[2048,"0000000000000002"]]}"#;
        let got = parse_digest(line).unwrap();
        assert_eq!(got.node, 2);
        assert_eq!(got.applied, 4100);
        assert_eq!(
            got.checkpoints,
            vec![
                (1024, "0000000000000001".into()),
                (2048, "0000000000000002".into())
            ]
        );
        assert!(parse_digest("error: the node did not answer").is_err());
    }

    #[test]
    fn same_position_compares_the_live_hash() {
        let v = compare(&[d(1, 50, "a", &[]), d(2, 50, "a", &[]), d(3, 50, "a", &[])]);
        assert_eq!(
            v,
            Verdict::Agree {
                at: 50,
                live: true,
                nodes: 3
            }
        );
        let v = compare(&[d(1, 50, "a", &[]), d(2, 50, "b", &[])]);
        assert_eq!(v, Verdict::Differ { at: 50, live: true });
    }

    #[test]
    fn different_positions_compare_the_latest_common_checkpoint() {
        let v = compare(&[
            d(1, 3100, "x", &[(1024, "p"), (2048, "q"), (3072, "r")]),
            d(2, 3050, "y", &[(1024, "p"), (2048, "q"), (3072, "r")]),
            d(3, 2900, "z", &[(1024, "p"), (2048, "q")]),
        ]);
        assert_eq!(
            v,
            Verdict::Agree {
                at: 2048,
                live: false,
                nodes: 3
            }
        );
        let v = compare(&[
            d(1, 3100, "x", &[(2048, "q")]),
            d(2, 3050, "y", &[(2048, "Q")]),
        ]);
        assert_eq!(
            v,
            Verdict::Differ {
                at: 2048,
                live: false
            }
        );
    }

    #[test]
    fn too_few_answers_or_no_common_position_is_unknown() {
        assert!(matches!(compare(&[d(1, 5, "a", &[])]), Verdict::Unknown(_)));
        assert!(matches!(
            compare(&[d(1, 900, "a", &[]), d(2, 800, "b", &[])]),
            Verdict::Unknown(_)
        ));
    }
}
