"""Tests for analysis/phase2_claims.py on synthetic client and node logs."""

import csv
import json
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import phase2_claims  # noqa: E402


def claim(ts, req, outcome, spec=False, phase="measure", **kw):
    return {"kind": "lease_claim", "ts_ns": ts, "req": req, "op": kw.pop("op", "claim_resource"),
            "outcome": outcome, "speculative": spec, "phase": phase, "latency_us": kw.pop("lat", 4000), **kw}


def make_run(root: Path, name: str, x: int) -> Path:
    run = root / name
    run.mkdir()
    (run / "meta.json").write_text(json.dumps({"label": f"t{x}", "series": "contention, a", "x": x, "seed": 1,
                                               "loadgen": {"resolve_every_secs": 2}}))
    ms = 1_000_000
    evs = [{"kind": "client_send", "ts_ns": 100, "phase": "measure"},
           {"kind": "client_send", "ts_ns": 100 * ms, "phase": "measure"},
           # Warm-up: not counted.
           claim(50, "w", "claimed", phase="warmup"),
           claim(200, "a", "claimed"),
           claim(210, "b", "refused", reason="units not available"),
           claim(220, "c", "refused", reason="no open incident with that id", op="claim_task"),
           claim(230, "d", "refused", reason="the task is already claimed", op="claim_task", lat=8000),
           # Speculative, replayed on reconnection.
           claim(300, "s1", "claimed", spec=True, phase="reconcile", version_changed=True),
           claim(310, "s2", "claimed", spec=True, phase="reconcile", version_changed=False),
           claim(10 * ms, "s3", "reconciling", spec=True, phase="reconcile", other="a",
                 claimed_at_ms=1_000, expires_at_ms=9_000),
           claim(20 * ms, "s4", "reconciling", spec=True, phase="reconcile", other="x",
                 claimed_at_ms=1_000, expires_at_ms=5_000),
           claim(30 * ms, "s6", "reconciling", spec=True, phase="reconcile", other="y",
                 claimed_at_ms=1_000, expires_at_ms=5_000),
           claim(340, "s5", "refused", spec=True, phase="reconcile", reason="units not available: held"),
           claim(350, "s7", "refused", spec=True, phase="reconcile", reason="the resource has expired"),
           # Replays outside the window: not counted.
           claim(90, "s0", "reconciling", spec=True, phase="reconcile"),
           claim(101 * ms, "s9", "claimed", spec=True, phase="reconcile"),
           # Releases: a plain one, and y's, which ended s6's pair 2 ms in.
           {**claim(400, "r", "released", op="release_lease"), "lease": "z"},
           {**claim(32 * ms, "r2", "released", op="release_lease"), "lease": "y", "other": "s6"},
           # The owner resolved s3's pair 1.5 ms after it formed.
           {"kind": "lease_resolved", "ts_ns": 10 * ms + 1_500_000, "keep": "a", "drop": "s3",
            "reconciling_ms": 1}]
    text = "".join(json.dumps(e) + "\n" for e in evs)
    (run / "client1-0.jsonl").write_text(text + '{"kind": "lease_cl')
    nodes = [{"kind": "replan", "req": "a"}, {"kind": "replan", "req": "a"}, {"kind": "replan", "req": "zz"}]
    (run / "cloud1-node.jsonl").write_text("".join(json.dumps(e) + "\n" for e in nodes))
    return run


def test_a_run_gives_conflicts_by_type_latency_stale_and_time_in_reconciling():
    with tempfile.TemporaryDirectory() as d:
        r = phase2_claims.analyse_run(make_run(Path(d), "conflict-t8-s1", 8))
        assert (r["online"], r["speculative"]) == (4, 7)
        assert (r["online_granted"], r["online_refused_held"], r["online_not_claimable"]) == (1, 2, 1)
        assert (r["speculative_auto"], r["speculative_unchanged"]) == (1, 1)
        assert r["speculative_reconciling"] == 3
        assert (r["speculative_refused_held"], r["speculative_not_claimable"]) == (1, 1)
        assert r["held_refused_share"] == 0.5
        assert r["claim_ms_p50"] == 4.0
        # Two stale rejections of claim `a`; the third replan is not a claim's.
        assert (r["stale_rejections"], r["claims_rejected_stale_share"]) == (2, 0.25)
        # s3 by its owner (1.5 ms), s6 by a release (2 ms), s4 by expiry (4 s).
        assert (r["pairs"], r["pairs_by_owner"], r["pairs_by_release"], r["pairs_by_expiry"]) == (3, 1, 1, 1)
        assert (r["owner_ms_p50"], r["release_ms_p50"], r["expiry_ms_p50"]) == (1.5, 2.0, 4000)


def test_the_command_summarises_configurations():
    with tempfile.TemporaryDirectory() as d:
        raw = Path(d) / "raw"
        raw.mkdir()
        make_run(raw, "conflict-t2-s1", 2)
        make_run(raw, "conflict-t2-s2", 2)
        make_run(raw, "conflict-t8-s1", 8)
        out = Path(d) / "out"
        assert phase2_claims.main([str(raw), "--out", str(out)]) == 0
        md = (out / "conflict.md").read_text()
        assert "| contention, a | 2 | 2 |" in md and "| contention, a | 8 | 1 |" in md
        assert (out / "conflict-runs.csv").read_text().count("\n") == 4
        with open(out / "conflict-runs.csv", newline="") as f:
            assert {r["series"] for r in csv.DictReader(f)} == {"contention, a"}
