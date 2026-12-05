"""Offline operation measurements (Phase 2, workstream E; design log DL-087).

    python analysis/phase2_offline.py results/raw/offline --out results/summary/offline

Started by Sara; rewritten in integration to read the events the client
middleware emits (`crates/client/src/offline.rs`). Each client process logs,
per offline episode:

- `offline_start` (`queued`), `offline_end` (`offline_ms`, `queued`),
- `offline_queued` for every write that joined the outbox,
- `offline_read` (`cached`) for every read made while offline,
- `conflict` (`conflict_type`: `concurrent_update`, `refused_on_replay`),
- `reconciled` (`offline_ms`, `delay_ms`, `replayed`, `obsolete_dropped`,
  `fetched`, `pages`, `concurrent_updates`, `refused_on_replay`, `upto`).

Per run: the reconciliation delay (from the link coming back to online
again, with the catch-up, the replay and the second catch-up), how much was
replayed and fetched per episode, the conflicts by type, and how many
offline reads the cache answered. Per configuration: means over seeds with
Student-t 95% intervals. Writes offline.md, offline-runs.csv and
offline-delay.png into --out. All times are on one process's clock.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import sys
from collections import defaultdict
from pathlib import Path

import numpy as np
from scipy import stats


def events(path: Path):
    """The events of one log; a line cut off by a killed process is skipped."""
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                yield json.loads(line)
            except json.JSONDecodeError:
                continue


def pct(v, q):
    return float(np.percentile(v, q)) if len(v) else math.nan


def mean(v):
    return float(np.mean(v)) if len(v) else math.nan


def analyse_run(run: Path) -> dict | None:
    """One run's episodes. Only episodes that began inside the measured
    window count (the window: first to last client send of phase `measure`),
    each paired, per process, with the `reconciled` that ended it. `stranded`
    is a check that must be 0: writes queued in those episodes that were
    neither replayed nor dropped (obsolete or unsendable)."""
    meta_path = run / "meta.json"
    meta = json.loads(meta_path.read_text()) if meta_path.exists() else {}
    window = [math.inf, -math.inf]
    per_file = []
    for f in sorted(run.glob("client*-[0-9]*.jsonl")):
        evs = []
        for e in events(f):
            k = e.get("kind")
            if k == "client_send" and e.get("phase") == "measure":
                window[0] = min(window[0], e["ts_ns"])
                window[1] = max(window[1], e["ts_ns"])
            elif k in ("offline_start", "offline_queued", "offline_read", "conflict", "reconciled"):
                evs.append(e)
        per_file.append(evs)
    rec, queued, reads, cached, starts = [], 0, 0, 0, 0
    conflicts: dict[str, int] = defaultdict(int)
    for evs in per_file:
        inside = False
        for e in evs:
            k = e.get("kind")
            if k == "offline_start":
                inside = window[0] <= e["ts_ns"] <= window[1]
                starts += inside
            elif not inside:
                continue
            elif k == "offline_queued" and "error" not in e:
                queued += 1
            elif k == "offline_read":
                reads += 1
                cached += bool(e.get("cached"))
            elif k == "conflict":
                conflicts[str(e.get("conflict_type", "?"))] += 1
            elif k == "reconciled":
                rec.append(e)
                inside = False
    if not starts:
        return None
    delay = [e.get("delay_ms", 0) for e in rec]
    done = sum(e.get("replayed", 0) + e.get("obsolete_dropped", 0) + e.get("unsendable", 0) for e in rec)
    return {
        "run": run.name,
        "label": meta.get("label", run.name),
        "series": meta.get("series", "offline"),
        "x": meta.get("x"),
        "x_name": meta.get("x_name", "x"),
        "seed": meta.get("seed"),
        "episodes": starts,
        "reconciled": len(rec),
        "offline_ms_mean": mean([e.get("offline_ms", 0) for e in rec]),
        "delay_ms_mean": mean(delay),
        "delay_ms_p50": pct(delay, 50),
        "delay_ms_p95": pct(delay, 95),
        "delay_ms_max": max(delay) if delay else math.nan,
        "replayed_per_episode": mean([e.get("replayed", 0) for e in rec]),
        "fetched_per_episode": mean([e.get("fetched", 0) for e in rec]),
        "pages_per_episode": mean([e.get("pages", 0) for e in rec]),
        "obsolete_dropped": sum(e.get("obsolete_dropped", 0) for e in rec),
        "unsendable": sum(e.get("unsendable", 0) for e in rec),
        "queued": queued,
        "stranded": queued - done if len(rec) == starts else math.nan,
        "offline_reads": reads,
        "offline_reads_cached": cached,
        "concurrent_updates": conflicts.get("concurrent_update", 0),
        "refused_on_replay": conflicts.get("refused_on_replay", 0),
        "unreconciled": starts - len(rec),
    }


def ci95(v):
    v = [x for x in v if x == x]
    if not v:
        return math.nan, math.nan
    m = float(np.mean(v))
    if len(v) < 2:
        return m, math.nan
    return m, stats.t.ppf(0.975, len(v) - 1) * float(np.std(v, ddof=1)) / math.sqrt(len(v))


COLUMNS = [
    ("offline_ms_mean", "offline (ms)"),
    ("delay_ms_p50", "reconciliation delay p50 (ms)"),
    ("delay_ms_p95", "delay p95 (ms)"),
    ("replayed_per_episode", "replayed / episode"),
    ("fetched_per_episode", "fetched / episode"),
    ("pages_per_episode", "pages / episode"),
]
TOTALS = ["episodes", "reconciled", "unreconciled", "queued", "stranded", "obsolete_dropped",
          "unsendable", "concurrent_updates", "refused_on_replay", "offline_reads", "offline_reads_cached"]


def summarise(rows):
    groups = defaultdict(list)
    for r in rows:
        groups[(str(r["series"]), r["x"], r["label"])].append(r)
    out = []
    for (series, x, label), rs in sorted(groups.items(), key=lambda g: (g[0][0], g[0][1] or 0)):
        s = {"series": series, "x": x, "label": label, "seeds": len(rs), "x_name": rs[0]["x_name"]}
        for k, _ in COLUMNS:
            s[k] = ci95([r[k] for r in rs])
        for k in TOTALS:
            s[k] = sum(r[k] for r in rs)
        out.append(s)
    return out


def fmt(mh):
    m, h = mh
    if m != m:
        return "-"
    return f"{m:.1f}" if h != h else f"{m:.1f} ± {h:.1f}"


def write_outputs(rows, summary, out: Path):
    out.mkdir(parents=True, exist_ok=True)
    keys = list(rows[0].keys())
    with open(out / "offline-runs.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(keys)
        for r in rows:
            w.writerow([r[k] for k in keys])
    lines = [
        "# Offline operation: reconciliation (workstream E, DL-087)",
        "",
        "Means over seeds with 95% Student-t intervals. Delay: from the link coming back",
        "to online again (catch-up, replay of the outbox, catch-up).",
        "",
        "| series | x | seeds | " + " | ".join(n for _, n in COLUMNS) + " |",
        "|---|---|---|" + "---|" * len(COLUMNS),
    ]
    for s in summary:
        lines.append(f"| {s['series']} | {s['x']} | {s['seeds']} | " + " | ".join(fmt(s[k]) for k, _ in COLUMNS) + " |")
    lines += ["", "| series | x | " + " | ".join(TOTALS) + " |", "|---|---|" + "---|" * len(TOTALS)]
    for s in summary:
        lines.append(f"| {s['series']} | {s['x']} | " + " | ".join(str(s[k]) for k in TOTALS) + " |")
    (out / "offline.md").write_text("\n".join(lines) + "\n")
    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return
    by_series = defaultdict(list)
    for s in summary:
        if s["x"] is not None:
            by_series[s["series"]].append(s)
    if not by_series:
        return
    # One panel per series: the series vary different things (seconds
    # offline, offered load), so they do not share an axis.
    fig, axes = plt.subplots(1, len(by_series), figsize=(5.2 * len(by_series), 4), squeeze=False)
    for ax, (series, ss) in zip(axes[0], sorted(by_series.items())):
        ss.sort(key=lambda s: s["x"])
        xs = [s["x"] for s in ss]
        for key, name in (("delay_ms_p50", "p50"), ("delay_ms_p95", "p95")):
            m = [s[key][0] for s in ss]
            h = [0 if s[key][1] != s[key][1] else s[key][1] for s in ss]
            ax.errorbar(xs, m, yerr=h, marker="o", capsize=3, label=name)
        ax.set_xlabel(ss[0]["x_name"])
        ax.set_ylabel("reconciliation delay (ms)")
        ax.set_title(series)
        ax.grid(alpha=0.3)
        ax.legend()
    fig.tight_layout()
    fig.savefig(out / "offline-delay.png", dpi=150)
    plt.close(fig)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("raw", type=Path, help="folder of run folders (or one run folder)")
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args(argv)
    runs = [a.raw] if any(a.raw.glob("client*-[0-9]*.jsonl")) else sorted(p for p in a.raw.iterdir() if p.is_dir())
    rows = [r for r in (analyse_run(p) for p in runs) if r]
    if not rows:
        print(f"no offline episodes under {a.raw}", file=sys.stderr)
        return 1
    summary = summarise(rows)
    write_outputs(rows, summary, a.out)
    print((a.out / "offline.md").read_text())
    return 0


if __name__ == "__main__":
    sys.exit(main())
