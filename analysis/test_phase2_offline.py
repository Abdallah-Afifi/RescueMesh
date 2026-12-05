"""Tests for analysis/phase2_offline.py on synthetic client logs."""

import csv
import json
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import phase2_offline  # noqa: E402


def make_run(root: Path, name: str, x: int, delays) -> Path:
    run = root / name
    run.mkdir()
    (run / "meta.json").write_text(json.dumps({"label": f"d{x}", "series": "offline, a", "x": x, "seed": 1}))
    evs = [{"kind": "client_send", "ts_ns": 1, "phase": "measure"},
           {"kind": "client_send", "ts_ns": 10_000, "phase": "measure"}]
    # An episode in the warm-up, before the window: not counted.
    evs += [{"kind": "offline_start", "ts_ns": 0, "queued": 0},
            {"kind": "offline_queued", "ts_ns": 0, "op": "x", "queued": 1},
            {"kind": "reconciled", "ts_ns": 0, "delay_ms": 99999, "replayed": 1}]
    for i, d in enumerate(delays):
        evs.append({"kind": "offline_start", "ts_ns": 100 + i, "queued": 0})
        evs += [{"kind": "offline_queued", "op": "report_incident", "queued": k + 1} for k in range(3)]
        evs.append({"kind": "offline_read", "op": "query", "cached": i % 2 == 0})
        evs.append({"kind": "offline_end", "offline_ms": x * 1000, "queued": 3})
        evs.append({"kind": "conflict", "conflict_type": "concurrent_update"})
        evs.append({"kind": "reconciled", "offline_ms": x * 1000, "delay_ms": d, "replayed": 3,
                    "obsolete_dropped": 0, "fetched": 40, "pages": 1, "concurrent_updates": 1,
                    "refused_on_replay": 0, "upto": 100})
    text = "".join(json.dumps(e) + "\n" for e in evs)
    # A killed process can leave half a line at the end: skipped.
    (run / "client1-0.jsonl").write_text(text + '{"kind": "reconc')
    return run


def test_a_run_gives_delay_replay_and_conflicts():
    with tempfile.TemporaryDirectory() as d:
        r = phase2_offline.analyse_run(make_run(Path(d), "offline-d10-s1", 10, [100, 200, 300]))
        assert (r["episodes"], r["reconciled"], r["unreconciled"]) == (3, 3, 0)
        assert r["delay_ms_p50"] == 200 and r["delay_ms_max"] == 300
        assert r["replayed_per_episode"] == 3 and r["fetched_per_episode"] == 40
        assert (r["queued"], r["offline_reads"], r["offline_reads_cached"]) == (9, 3, 2)
        assert r["stranded"] == 0, "every queued write was replayed"
        assert (r["concurrent_updates"], r["refused_on_replay"]) == (3, 0)


def test_the_command_summarises_configurations():
    with tempfile.TemporaryDirectory() as d:
        raw = Path(d) / "raw"
        raw.mkdir()
        make_run(raw, "offline-d5-s1", 5, [50, 60])
        make_run(raw, "offline-d5-s2", 5, [70])
        make_run(raw, "offline-d20-s1", 20, [400])
        out = Path(d) / "out"
        assert phase2_offline.main([str(raw), "--out", str(out)]) == 0
        md = (out / "offline.md").read_text()
        assert "| offline, a | 5 | 2 |" in md and "| offline, a | 20 | 1 |" in md
        assert (out / "offline-runs.csv").read_text().count("\n") == 4
        with open(out / "offline-runs.csv", newline="") as f:
            assert {r["series"] for r in csv.DictReader(f)} == {"offline, a"}
