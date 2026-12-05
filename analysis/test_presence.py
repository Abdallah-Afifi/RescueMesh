"""Tests for analysis/presence.py on a synthetic run folder."""

import csv
import json
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import presence  # noqa: E402

S = 1_000_000_000  # one second in ns


def write(path: Path, evs):
    path.write_text("".join(json.dumps(e) + "\n" for e in evs))


def make_run(root: Path, name: str, mismatch: bool = False, silence: bool = False) -> Path:
    run = root / name
    run.mkdir()
    (run / "meta.json").write_text(json.dumps(
        {"label": "u10", "series": "presence, a", "x": 10, "seed": 1, "concurrent_users": 10}))
    client = []
    for i in range(10):
        t = 100 * S + i * S
        client.append({"kind": "client_send", "ts_ns": t, "phase": "measure", "op": "report_incident"})
        client.append({"kind": "client_reply", "ts_ns": t + 5_000_000, "phase": "measure", "op": "report_incident",
                       "outcome": "ok", "latency_us": 5_000 + 1_000 * i})
        client.append({"kind": "client_reply", "ts_ns": t + 2_000_000, "phase": "measure", "op": "presence_refresh",
                       "outcome": "ok", "latency_us": 2_000})
        client.append({"kind": "discovery_query", "ts_ns": t, "cached": i % 2 == 0, "latency_us": 300})
    write(run / "client1-0.jsonl", client)
    for node in (1, 2, 3):
        evs = []
        if silence and node == 2:
            evs.append({"kind": "inject_start", "ts_ns": 103 * S, "node": node})
            evs.append({"kind": "inject_end", "ts_ns": 106 * S, "node": node})
        # Two memory samples a minute apart in the window: 100 MB, then 160 MB.
        evs.append({"kind": "resource_sample", "scope": "node", "node": node, "ts_ns": 100 * S, "rss_bytes": 100 * 2**20})
        evs.append({"kind": "resource_sample", "scope": "node", "node": node, "ts_ns": 106 * S, "rss_bytes": 106 * 2**20})
        for seq in range(1, 9):
            outcome = "refreshed"
            if mismatch and node == 3 and seq == 4:
                outcome = "ignored_stale"
            evs.append({"kind": "presence_register", "node": node, "seq": seq, "user": f"1.0.{seq}",
                        "op": "presence_refresh", "outcome": outcome,
                        "ts_ns": 100 * S + seq * S + node * 1_000_000})
        write(run / f"cloud{node}-node.jsonl", evs)
    return run


def test_a_run_gives_latency_convergence_and_agreement():
    with tempfile.TemporaryDirectory() as d:
        r = presence.analyse_run(make_run(Path(d), "presence-u10-s1"))
        assert r["report_n"] == 10
        assert abs(r["report_p50_ms"] - 9.5) < 1e-9
        assert r["presence_n"] == 10
        assert r["entries_on_all_three"] == 8
        assert r["entries_missing_somewhere"] == 0
        assert r["outcome_mismatches"] == 0
        # Node 3 applies each entry 2 ms after node 1.
        assert abs(r["converge_max_ms"] - 2.0) < 1e-9
        assert r["discovery_n"] == 5 and r["discovery_cached"] == 5
        assert abs(r["rss_max_mb"] - 106) < 1e-9
        assert abs(r["rss_growth_mb_per_min"] - 60) < 1e-6
        # Entries 1..8 applied 1 s apart from 101 s; the window is 100-109 s.
        assert abs(r["log_entries_per_s"] - 7 / 9) < 1e-9


def test_a_differing_outcome_and_writes_during_a_silence_are_counted():
    with tempfile.TemporaryDirectory() as d:
        r = presence.analyse_run(make_run(Path(d), "presence-u10-s1", mismatch=True, silence=True))
        assert r["outcome_mismatches"] == 1
        assert r["silences"] == 1
        # Entries 3, 4 and 5 are first applied between 103 s and 106 s.
        assert r["committed_during_silence"] == 3


def test_clock_offsets_are_removed_before_comparing_machines():
    with tempfile.TemporaryDirectory() as d:
        run = make_run(Path(d), "presence-u10-s1")
        # cloud3's clock runs 2 ms ahead, which is exactly its apply lag.
        path = run / "cloud3-node.jsonl"
        evs = [json.loads(x) for x in path.read_text().splitlines()]
        for e in evs:
            e["machine"] = "cloud3"
        evs.insert(0, {"kind": "clock_offset", "machine": "cloud3", "ts_ns": 1, "offset_ns": 2_000_000})
        write(path, evs)
        r = presence.analyse_run(run)
        # Node 2 still applies 1 ms after node 1; node 3 now at the same time.
        assert abs(r["converge_max_ms"] - 1.0) < 1e-9


def test_the_command_writes_its_tables():
    with tempfile.TemporaryDirectory() as d:
        raw = Path(d) / "raw"
        raw.mkdir()
        make_run(raw, "presence-u10-s1")
        make_run(raw, "presence-u10-s2")
        out = Path(d) / "out"
        assert presence.main([str(raw), "--out", str(out)]) == 0
        md = (out / "presence.md").read_text()
        assert "| presence, a | 10 | 2 |" in md
        assert (out / "presence-runs.csv").read_text().count("\n") == 3
        # A series with a comma stays one field (a real CSV reader).
        with open(out / "presence-runs.csv", newline="") as f:
            assert {r["series"] for r in csv.DictReader(f)} == {"presence, a"}
