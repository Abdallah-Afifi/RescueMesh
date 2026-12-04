"""Tests for analysis/phase2_claims.py on synthetic client and node logs."""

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
    (run / "meta.json").write_text(json.dumps({"label": f"t{x}", "series": "contention", "x": x, "seed": 1}))
    evs = [{"kind": "client_send", "ts_ns": 100, "phase": "measure"},
           {"kind": "client_send", "ts_ns": 10_000, "phase": "measure"},
           # Warm-up: not counted.
           claim(50, "w", "claimed", phase="warmup"),
           claim(200, "a", "claimed"),
           claim(210, "b", "refused", reason="units not available"),
           claim(220, "c", "refused", reason="no open incident with that id", op="claim_task"),
           claim(230, "d", "refused", reason="the task is already claimed", op="claim_task", lat=8000),
           # Speculative, replayed on reconnection.
           claim(300, "s1", "claimed", spec=True, phase="reconcile", version_changed=True),
           claim(310, "s2", "claimed", spec=True, phase="reconcile", version_changed=False),
           claim(320, "s3", "reconciling", spec=True, phase="reconcile", other="a",
                 claimed_at_ms=1_000, expires_at_ms=9_000),
           claim(330, "s4", "reconciling", spec=True, phase="reconcile", other="x",
                 claimed_at_ms=1_000, expires_at_ms=5_000),
           claim(340, "s5", "refused", spec=True, phase="reconcile", reason="units not available: held"),
           # Replays before the window: not counted.
           claim(90, "s0", "reconciling", spec=True, phase="reconcile"),
           # Not a claim.
           claim(400, "r", "accepted", op="release_lease"),
           {"kind": "lease_resolved", "ts_ns": 500, "keep": "a", "drop": "s3", "reconciling_ms": 1500}]
    text = "".join(json.dumps(e) + "\n" for e in evs)
    (run / "client1-0.jsonl").write_text(text + '{"kind": "lease_cl')
    nodes = [{"kind": "replan", "req": "a"}, {"kind": "replan", "req": "a"}, {"kind": "replan", "req": "zz"}]
    (run / "cloud1-node.jsonl").write_text("".join(json.dumps(e) + "\n" for e in nodes))
    return run


def test_a_run_gives_conflicts_by_type_latency_stale_and_time_in_reconciling():
    with tempfile.TemporaryDirectory() as d:
        r = phase2_claims.analyse_run(make_run(Path(d), "conflict-t8-s1", 8))
        assert (r["online"], r["speculative"]) == (4, 5)
        assert (r["online_granted"], r["online_race_refused"], r["online_not_claimable"]) == (1, 2, 1)
        assert (r["speculative_auto"], r["speculative_unchanged"]) == (1, 1)
        assert (r["speculative_reconciling"], r["speculative_refused"]) == (2, 1)
        assert r["race_refused_share"] == 0.5 and r["reconciling_share"] == 0.4
        assert r["claim_ms_p50"] == 4.0
        # Two stale rejections of claim `a`; the third replan is not a claim's.
        assert (r["stale_rejections"], r["claims_rejected_stale_share"]) == (2, 0.25)
        # One pair resolved by its owner (1.5 s), one ended by expiry (4 s).
        assert (r["pairs"], r["pairs_resolved_by_owner"]) == (2, 1)
        assert r["resolved_ms_p50"] == 1500 and r["reconciling_ms_p50"] == 2750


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
        assert "| contention | 2 | 2 |" in md and "| contention | 8 | 1 |" in md
        assert (out / "conflict-runs.csv").read_text().count("\n") == 4
