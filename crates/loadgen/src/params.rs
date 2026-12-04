//! Command-line parameters shared by the frontend and its workers. The
//! frontend passes them on unchanged, so they are defined once.

use clap::{Args, ValueEnum};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Mode {
    /// Poisson arrivals at a fixed rate, whatever the system does. Use for
    /// latency curves: a slow system cannot slow the offered load down.
    Open,
    /// Each user sends its next request after the previous reply (plus think
    /// time). Use for peak throughput.
    Closed,
}

impl Mode {
    pub fn as_str(self) -> &'static str {
        match self {
            Mode::Open => "open",
            Mode::Closed => "closed",
        }
    }
}

#[derive(Debug, Clone, Args)]
pub struct LoadParams {
    /// Client processes started on this machine (K).
    #[arg(long, default_value_t = 4)]
    pub processes: u16,
    /// Simulated users in each process (M).
    #[arg(long, default_value_t = 50)]
    pub users: u32,
    #[arg(long, value_enum, default_value_t = Mode::Closed)]
    pub mode: Mode,
    /// Open loop: arrival rate for the whole machine, requests per second.
    #[arg(long, default_value_t = 100.0)]
    pub rate: f64,
    /// Closed loop: mean think time between a reply and the next request, in
    /// milliseconds (exponentially distributed). 0 means none.
    #[arg(long, default_value_t = 0)]
    pub think_ms: u64,
    /// Length of the measured window in seconds; 0 runs until Ctrl-C.
    #[arg(long, default_value_t = 60)]
    pub duration_secs: u64,
    /// Seconds of load before the measured window, discarded by the analysis.
    #[arg(long, default_value_t = 10)]
    pub warmup_secs: u64,
    /// After the window, how long to wait for outstanding requests.
    #[arg(long, default_value_t = 30)]
    pub drain_secs: u64,
    /// Seed of the operation mix. The same seed gives every user the same
    /// sequence of operations in every run.
    #[arg(long, default_value_t = 1)]
    pub seed: u64,
    /// Operation mix as weights, e.g. `report=60,offer=20,update=15,query=5`.
    #[arg(long, default_value = "report=60,offer=20,update=15,query=5")]
    pub mix: String,
    /// Open loop: new arrivals are dropped (and counted) while this many
    /// requests are outstanding in one process, so a saturated system cannot
    /// exhaust the client machine's memory.
    #[arg(long, default_value_t = 20_000)]
    pub max_inflight: usize,
    /// Phase 2: every user also registers in the directory, refreshes its
    /// registration, and leaves at the end (the lease and refresh interval
    /// come from the config's `[presence]`). Off by default, so the Phase 1
    /// sweeps are unchanged.
    #[arg(long)]
    pub presence: bool,
    /// With `--presence`: mean seconds between one user's zone moves
    /// (exponentially distributed); 0 means never.
    #[arg(long, default_value_t = 0.0)]
    pub move_every_secs: f64,
    /// With `--presence`: mean seconds between one user's discovery queries;
    /// 0 means never.
    #[arg(long, default_value_t = 0.0)]
    pub discover_every_secs: f64,
    /// Phase 2 offline episodes (DL-087): each client process's link goes
    /// down for this many seconds at a time; 0 means never.
    #[arg(long, default_value_t = 0.0)]
    pub offline_secs: f64,
    /// Mean seconds between the end of one episode and the start of the
    /// next (exponential); 0 means only one episode.
    #[arg(long, default_value_t = 0.0)]
    pub offline_every_secs: f64,
    /// Seconds from the start of the load to the first episode; by default
    /// drawn like the gaps (at once if there are no gaps).
    #[arg(long)]
    pub offline_first_secs: Option<f64>,
    /// While online, how often each process brings its local cache up to
    /// date, in seconds.
    #[arg(long, default_value_t = 2.0)]
    pub cache_sync_secs: f64,
    /// Only processes `0..N` of each client machine go offline; by default
    /// all of them (the share of offline claimants, DL-090).
    #[arg(long)]
    pub offline_processes: Option<u16>,
    /// Claims (`claim` and `task` in the mix, DL-090) aim at this many
    /// resources and as many open incidents, the same for every process:
    /// fewer targets, more contention.
    #[arg(long, default_value_t = 8)]
    pub claim_targets: usize,
    /// The lease a claim asks for, in seconds.
    #[arg(long, default_value_t = 10.0)]
    pub claim_lease_secs: f64,
    /// How often an item's owner looks for pairs in `Reconciling` on the
    /// claim targets it owns, and resolves them, in seconds.
    #[arg(long, default_value_t = 2.0)]
    pub resolve_every_secs: f64,
    /// Phase 2 peer layer (workstream B, DL-091): each worker runs a peer
    /// listener, its users register its address as their endpoint, and a
    /// committed report is published to the zone's followers directly.
    /// Needs `--presence`. Strategy, `f` and `h` come from the config's
    /// `[p2p]`.
    #[arg(long)]
    pub p2p: bool,
    /// With `--p2p`: per thousand incident summaries received, how many a
    /// following user acknowledges to the zone.
    #[arg(long, default_value_t = 100)]
    pub p2p_ack_permille: u32,
}

impl LoadParams {
    /// The same parameters as command-line arguments for a worker.
    pub fn to_cli(&self) -> Vec<String> {
        let mut v = vec![
            "--processes".into(),
            self.processes.to_string(),
            "--users".into(),
            self.users.to_string(),
            "--mode".into(),
            self.mode.as_str().into(),
            "--rate".into(),
            self.rate.to_string(),
            "--think-ms".into(),
            self.think_ms.to_string(),
            "--duration-secs".into(),
            self.duration_secs.to_string(),
            "--warmup-secs".into(),
            self.warmup_secs.to_string(),
            "--drain-secs".into(),
            self.drain_secs.to_string(),
            "--seed".into(),
            self.seed.to_string(),
            "--mix".into(),
            self.mix.clone(),
            "--max-inflight".into(),
            self.max_inflight.to_string(),
        ];
        if self.presence {
            v.push("--presence".into());
        }
        v.extend([
            "--move-every-secs".into(),
            self.move_every_secs.to_string(),
            "--discover-every-secs".into(),
            self.discover_every_secs.to_string(),
            "--offline-secs".into(),
            self.offline_secs.to_string(),
            "--offline-every-secs".into(),
            self.offline_every_secs.to_string(),
            "--cache-sync-secs".into(),
            self.cache_sync_secs.to_string(),
        ]);
        if let Some(f) = self.offline_first_secs {
            v.extend(["--offline-first-secs".into(), f.to_string()]);
        }
        if let Some(n) = self.offline_processes {
            v.extend(["--offline-processes".into(), n.to_string()]);
        }
        if self.p2p {
            v.push("--p2p".into());
        }
        v.extend([
            "--p2p-ack-permille".into(),
            self.p2p_ack_permille.to_string(),
            "--claim-targets".into(),
            self.claim_targets.to_string(),
            "--claim-lease-secs".into(),
            self.claim_lease_secs.to_string(),
            "--resolve-every-secs".into(),
            self.resolve_every_secs.to_string(),
        ]);
        v
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.processes == 0 || self.users == 0 {
            return Err("--processes and --users must be positive".into());
        }
        if self.mode == Mode::Open && !(self.rate.is_finite() && self.rate > 0.0) {
            return Err("--rate must be positive in open-loop mode".into());
        }
        if self.max_inflight == 0 {
            return Err("--max-inflight must be positive".into());
        }
        for (name, x) in [
            ("--move-every-secs", self.move_every_secs),
            ("--discover-every-secs", self.discover_every_secs),
            ("--offline-secs", self.offline_secs),
            ("--offline-every-secs", self.offline_every_secs),
            (
                "--offline-first-secs",
                self.offline_first_secs.unwrap_or(0.0),
            ),
        ] {
            if !(x.is_finite() && x >= 0.0) {
                return Err(format!("{name} must be 0 or positive"));
            }
        }
        for (name, x) in [
            ("--cache-sync-secs", self.cache_sync_secs),
            ("--claim-lease-secs", self.claim_lease_secs),
            ("--resolve-every-secs", self.resolve_every_secs),
        ] {
            if !(x.is_finite() && x > 0.0) {
                return Err(format!("{name} must be positive"));
            }
        }
        if self.p2p && !self.presence {
            return Err("--p2p needs --presence: peers find each other in the directory".into());
        }
        if self.p2p_ack_permille > 1000 {
            return Err("--p2p-ack-permille must be 0 to 1000".into());
        }
        if !(1..=1024).contains(&self.claim_targets) {
            return Err("--claim-targets must be 1 to 1024".into());
        }
        crate::workload::Mix::parse(&self.mix).map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Parser)]
    struct Wrap {
        #[command(flatten)]
        p: LoadParams,
    }

    #[test]
    fn parameters_survive_the_trip_to_a_worker() {
        let a = Wrap::parse_from(["x", "--mode", "open", "--rate", "250.5", "--users", "7"]);
        let b = Wrap::parse_from(std::iter::once("x".to_owned()).chain(a.p.to_cli()));
        assert_eq!(b.p.mode, Mode::Open);
        assert_eq!(b.p.rate, 250.5);
        assert_eq!(b.p.users, 7);
        assert_eq!(b.p.mix, a.p.mix);
        assert_eq!(b.p.max_inflight, a.p.max_inflight);
        assert!(!b.p.presence);
        a.p.validate().unwrap();
        let c = Wrap::parse_from([
            "x",
            "--presence",
            "--move-every-secs",
            "30",
            "--discover-every-secs",
            "2.5",
        ]);
        let d = Wrap::parse_from(std::iter::once("x".to_owned()).chain(c.p.to_cli()));
        assert!(d.p.presence);
        assert_eq!((d.p.move_every_secs, d.p.discover_every_secs), (30.0, 2.5));
        let e = Wrap::parse_from([
            "x",
            "--offline-secs",
            "15",
            "--offline-every-secs",
            "40",
            "--offline-first-secs",
            "5",
        ]);
        let f = Wrap::parse_from(std::iter::once("x".to_owned()).chain(e.p.to_cli()));
        assert_eq!(
            (
                f.p.offline_secs,
                f.p.offline_every_secs,
                f.p.offline_first_secs
            ),
            (15.0, 40.0, Some(5.0))
        );
        let g = Wrap::parse_from([
            "x",
            "--offline-processes",
            "2",
            "--claim-targets",
            "4",
            "--claim-lease-secs",
            "7.5",
            "--resolve-every-secs",
            "1",
        ]);
        let h = Wrap::parse_from(std::iter::once("x".to_owned()).chain(g.p.to_cli()));
        assert_eq!(h.p.offline_processes, Some(2));
        assert_eq!(
            (
                h.p.claim_targets,
                h.p.claim_lease_secs,
                h.p.resolve_every_secs
            ),
            (4, 7.5, 1.0)
        );
        h.p.validate().unwrap();
        assert_eq!(d.p.offline_first_secs, None);
    }

    #[test]
    fn bad_values_are_rejected() {
        let mut p = Wrap::parse_from(["x"]).p;
        p.users = 0;
        assert!(p.validate().is_err());
        let mut p = Wrap::parse_from(["x", "--mode", "open"]).p;
        p.rate = 0.0;
        assert!(p.validate().is_err());
        let mut p = Wrap::parse_from(["x"]).p;
        p.mix = "report=0,offer=0".into();
        assert!(p.validate().is_err());
    }
}
