#!/usr/bin/env python3
"""Analyze Phase 2 offline/reconnect event logs without mixing them into Phase 1.

Usage: python analysis/phase2_offline.py results/raw/offline --out results/summary/offline
Accepts one run directory or a parent containing run directories and JSONL logs.
"""
from __future__ import annotations
import argparse, csv, json, statistics
from pathlib import Path

KINDS = {"offline_start", "offline_end", "reconciled", "pending_held", "pending_dropped"}

def read_events(root: Path):
    for path in root.rglob("*.jsonl"):
        with path.open(encoding="utf-8") as stream:
            for line_no, line in enumerate(stream, 1):
                try: row = json.loads(line)
                except json.JSONDecodeError as exc: raise ValueError(f"{path}:{line_no}: invalid JSON: {exc}")
                if row.get("kind") in KINDS: yield row

def summarize(root: Path):
    events = list(read_events(root))
    rec = [e for e in events if e["kind"] == "reconciled"]
    values = lambda key: [float(e[key]) for e in rec if e.get(key) is not None]
    def mean(key):
        xs = values(key); return statistics.fmean(xs) if xs else 0.0
    return {
        "events": len(events), "offline_sessions": sum(e["kind"] == "offline_start" for e in events),
        "reconciliations": len(rec), "mean_reconciliation_delay_ms": mean("reconciliation_delay_ms"),
        "replayed": sum(int(e.get("replayed", 0)) for e in rec),
        "committed_changes": sum(int(e.get("committed_changes", 0)) for e in rec),
        "peer_updates": sum(int(e.get("peer_updates", 0)) for e in rec),
        "obsolete_dropped": sum(int(e.get("obsolete_dropped", 0)) for e in rec) + sum(int(e.get("count", 1)) for e in events if e["kind"] == "pending_dropped"),
        "conflicts": sum(int(e.get("conflicts", 0)) for e in rec),
        "pending_held": sum(int(e.get("count", 1)) for e in events if e["kind"] == "pending_held"),
    }

def main():
    ap=argparse.ArgumentParser(description=__doc__); ap.add_argument("runs",type=Path); ap.add_argument("--out",type=Path,required=True); a=ap.parse_args()
    if not a.runs.exists(): ap.error(f"input does not exist: {a.runs}")
    result=summarize(a.runs); a.out.mkdir(parents=True,exist_ok=True)
    with (a.out/"offline_metrics.csv").open("w",newline="",encoding="utf-8") as f:
        w=csv.DictWriter(f,fieldnames=list(result)); w.writeheader(); w.writerow(result)
    lines=["# Phase 2 offline/reconciliation results\n\n", "Metrics are computed from JSONL events; missing event classes produce zero counts.\n\n", "| Metric | Value |\n|---|---:|\n"]
    lines += [f"| {k.replace('_',' ')} | {v:.3f} |\n" if isinstance(v,float) else f"| {k.replace('_',' ')} | {v} |\n" for k,v in result.items()]
    (a.out/"offline_summary.md").write_text("".join(lines),encoding="utf-8")
    print(f"wrote {a.out/'offline_summary.md'}")
if __name__ == "__main__": main()
