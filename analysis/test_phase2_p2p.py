"""Tests for analysis/phase2_p2p.py on synthetic client logs."""

import json
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import phase2_p2p  # noqa: E402

MS = 1_000_000


def write(path: Path, evs):
    path.write_text("".join(json.dumps(e) + "\n" for e in evs) + '{"kind": "p2p_re')


def make_run(root: Path, name: str, label: str) -> Path:
    run = root / name
    run.mkdir()
    (run / "meta.json").write_text(json.dumps({"label": label, "series": "s", "x": 1, "seed": 1}))
    window = [{"kind": "client_send", "ts_ns": 10 * MS, "phase": "measure"},
              {"kind": "client_send", "ts_ns": 1000 * MS, "phase": "measure"}]
    # Process 1.0 publishes u1 (zone 3) and u2 (zone 4) in the window, u0 before it.
    write(run / "client1-0.jsonl", window + [
        {"kind": "p2p_zones", "ts_ns": 0, "zones": [3]},
        {"kind": "p2p_send", "ts_ns": 5 * MS, "update": "1.0.0#0", "zone": 3},
        {"kind": "p2p_send", "ts_ns": 20 * MS, "update": "1.0.0#1", "zone": 3},
        {"kind": "p2p_send", "ts_ns": 30 * MS, "update": "1.0.0#2", "zone": 4},
    ])
    # 1.1 follows zone 3 and gets u1 twice (one duplicate).
    write(run / "client1-1.jsonl", [
        {"kind": "p2p_zones", "ts_ns": 0, "zones": [3, 4]},
        {"kind": "p2p_recv", "ts_ns": 21 * MS, "update": "1.0.0#1", "outcome": "delivered", "hop": 1, "latency_ms": 2},
        {"kind": "p2p_recv", "ts_ns": 22 * MS, "update": "1.0.0#1", "outcome": "duplicate", "hop": 2, "latency_ms": 3},
        {"kind": "p2p_recv", "ts_ns": 31 * MS, "update": "1.0.0#2", "outcome": "delivered", "hop": 1, "latency_ms": 4},
        {"kind": "p2p_forward", "ts_ns": 21 * MS, "update": "1.0.0#1", "targets": 1},
        {"kind": "pending_held", "update": "1.0.0#2", "to": "2.0.1"},
        {"kind": "pending_delivered", "to": "2.0.1", "updates": 1},
    ])
    # 2.0 follows zone 3 but misses u1; it does not follow zone 4.
    write(run / "client2-0.jsonl", [{"kind": "p2p_zones", "ts_ns": 0, "zones": [3]}])
    for p, b in (("client1-0", 100), ("client1-1", 50), ("client2-0", 0)):
        (run / f"{p}.summary.json").write_text(json.dumps(
            {"cloud_tx_bytes": 1000, "total": {"ok": 10}, "peer": {"bytes_tx": b}}))
    return run


def test_a_run_gives_ratio_latency_duplicates_and_bytes():
    with tempfile.TemporaryDirectory() as d:
        r = phase2_p2p.analyse_run(make_run(Path(d), "p2p-x-s1", "x"))
        assert r["processes"] == 3 and r["updates"] == 2
        # u1: one of its two followers; u2: its one follower.
        assert r["delivery_ratio"] == 0.75 and r["fully_delivered"] == 0.5
        assert r["latency_ms_p50"] == 3.0
        assert r["copies_per_update"] == 1.5 and r["duplicate_rate"] == 1 / 3
        assert (r["forwards"], r["pending_held"], r["pending_delivered"]) == (1, 1, 1)
        assert (r["peer_tx_bytes"], r["cloud_tx_bytes"], r["cloud_bytes_per_op"]) == (150, 3000, 100)


def test_the_command_summarises_configurations():
    with tempfile.TemporaryDirectory() as d:
        raw = Path(d) / "raw"
        raw.mkdir()
        make_run(raw, "p2p-a-s1", "a")
        make_run(raw, "p2p-a-s2", "a")
        make_run(raw, "p2p-b-s1", "b")
        out = Path(d) / "out"
        assert phase2_p2p.main([str(raw), "--out", str(out)]) == 0
        md = (out / "p2p.md").read_text()
        assert "| s | a | 3 | 2 |" in md and "| s | b | 3 | 1 |" in md
        assert (out / "p2p-runs.csv").read_text().count("\n") == 4
