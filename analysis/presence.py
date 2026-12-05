"""Phase 2 workstream A measurements (design log DL-086) from raw run folders.

    python analysis/presence.py results/raw/presence --out results/summary/presence

For every run (a folder with meta.json and the nodes' and clients' event logs):

- incident latency (report_incident, measured window): what presence costs the
  Phase 1 work it shares the commit path with;
- presence write latency (register, refresh, move) and the rate committed;
- convergence: for each committed presence entry, the time from the first node
  applying it to the last (all three applied it);
- agreement: whether the three nodes applied exactly the same presence writes
  with the same outcomes, entry by entry;
- discovery query latency (answers from a node, not the client's cache);
- under a silence: presence writes committed while the node was silent;
- memory: the nodes' largest resident size, and how fast it grows, since the
  log is held in memory and never truncated (DL-022), and log entries per
  second (from the presence entries' log positions).

Then one row per configuration: means over seeds with Student-t 95% intervals.
Writes presence.md, presence-runs.csv and presence-latency.png into --out.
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

PRESENCE_OPS = ("presence_register", "presence_refresh", "presence_move")


def events(path: Path):
    with open(path) as f:
        for line in f:
            line = line.strip()
            if line:
                try:
                    yield json.loads(line)
                except json.JSONDecodeError:
                    continue


def clock_offsets(run: Path) -> dict[str, float]:
    """Each machine's mean logged clock offset in ns, as `analyze.py` applies
    it: a timestamp minus its machine's offset is on the common clock.
    Machines without a usable offset are not corrected (0)."""
    sums: dict[str, list[float]] = defaultdict(list)
    for f in sorted(run.glob("*.jsonl")):
        with open(f) as fh:
            for line in fh:
                if '"clock_offset"' not in line:
                    continue
                try:
                    e = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if e.get("kind") == "clock_offset" and e.get("offset_ns") is not None:
                    sums[str(e.get("machine"))].append(float(e["offset_ns"]))
    return {m: sum(v) / len(v) for m, v in sums.items()}


def pct(v, q):
    return float(np.percentile(v, q)) if len(v) else math.nan


def analyse_run(run: Path) -> dict | None:
    meta_path = run / "meta.json"
    if not meta_path.exists():
        return None
    meta = json.loads(meta_path.read_text())
    offs = clock_offsets(run)

    def ts(e) -> int:
        """The event's time on the common clock (machines' offsets removed),
        so times from different machines can be compared on the real lab."""
        return int(e["ts_ns"] - round(offs.get(str(e.get("machine")), 0.0)))

    # Clients: latency by operation in the measured window, the window's
    # span, and discovery queries answered by a node.
    lat: dict[str, list[float]] = defaultdict(list)
    window = [math.inf, -math.inf]
    disc: list[tuple[int, bool, float]] = []
    for f in sorted(run.glob("client*-*.jsonl")):
        if f.name.endswith("frontend.jsonl"):
            continue
        for e in events(f):
            k = e.get("kind")
            if k == "client_send" and e.get("phase") == "measure":
                t = ts(e)
                window[0] = min(window[0], t)
                window[1] = max(window[1], t)
            elif k == "client_reply" and e.get("phase") == "measure" and e.get("outcome") == "ok":
                lat[e.get("op", "?")].append(e["latency_us"] / 1000.0)
            elif k == "discovery_query":
                disc.append((ts(e), bool(e.get("cached")), e["latency_us"] / 1000.0))
    # Filtered once the measured window is known.
    in_window = [d for d in disc if window[0] <= d[0] <= window[1]]
    disc_us = [ms for _, cached, ms in in_window if not cached]
    disc_cached = sum(1 for _, cached, _ in in_window if cached)
    span_s = (window[1] - window[0]) / 1e9 if window[1] > window[0] else math.nan

    # Nodes: when each applied each presence entry, and with what outcome.
    applied: dict[int, dict[tuple, tuple]] = {}
    silences = []
    rss: dict[int, list[tuple[int, int]]] = defaultdict(list)
    for f in sorted(run.glob("cloud*-node.jsonl")):
        node = None
        mine: dict[tuple, tuple] = {}
        for e in events(f):
            node = e.get("node", node)
            k = e.get("kind")
            if k == "presence_register":
                mine[(e["seq"], e["user"])] = (ts(e), e.get("op"), e.get("outcome"))
            elif k == "inject_start":
                silences.append([ts(e), None])
            elif k == "inject_end" and silences and silences[-1][1] is None:
                silences[-1][1] = ts(e)
            elif k == "resource_sample" and e.get("scope", "node") == "node" and "rss_bytes" in e:
                rss[e.get("node", 0)].append((ts(e), e["rss_bytes"]))
        if node is not None:
            applied[node] = mine

    nodes = sorted(applied)
    common = set.intersection(*(set(applied[n]) for n in nodes)) if len(nodes) == 3 else set()
    every = set.union(*(set(applied[n]) for n in nodes)) if nodes else set()
    mismatched = sum(
        1 for key in common if len({applied[n][key][1:] for n in nodes}) != 1
    )
    spread_ms = [
        (max(applied[n][key][0] for n in nodes) - min(applied[n][key][0] for n in nodes)) / 1e6
        for key in common
        if window[0] <= min(applied[n][key][0] for n in nodes) <= window[1]
    ]
    in_window = [key for key in common if window[0] <= min(applied[n][key][0] for n in nodes) <= window[1]]
    # Writes that changed the directory; ignored ones (stale retries, other
    # runs, pruned) are counted apart (DL-085).
    ignored_in_window = sum(1 for key in in_window if str(applied[nodes[0]][key][2]).startswith("ignored"))
    committed_in_window = len(in_window) - ignored_in_window
    during_silence = 0
    for start, end in silences:
        if end is None:
            continue
        during_silence += sum(
            1 for key in common if start <= min(applied[n][key][0] for n in nodes) <= end
        )

    # Memory over the measured window, per node: the largest size, and the
    # growth from the first to the last sample in the window.
    rss_max_mb, growth = math.nan, []
    for samples in rss.values():
        inside = [(t, b) for t, b in samples if window[0] <= t <= window[1]]
        if inside:
            rss_max_mb = max(x for x in (rss_max_mb, max(b for _, b in inside) / 2**20) if x == x)
        if len(inside) >= 2 and inside[-1][0] > inside[0][0]:
            mins = (inside[-1][0] - inside[0][0]) / 60e9
            growth.append((inside[-1][1] - inside[0][1]) / 2**20 / mins)
    seqs = sorted(key[0] for key in common if window[0] <= min(applied[n][key][0] for n in nodes) <= window[1])
    log_rate = (seqs[-1] - seqs[0]) / span_s if len(seqs) >= 2 and span_s == span_s and span_s > 0 else math.nan

    p_lat = [x for op in PRESENCE_OPS for x in lat.get(op, [])]
    rep = lat.get("report_incident", [])
    return {
        "run": run.name,
        "label": meta.get("label"),
        "series": meta.get("series"),
        "x": meta.get("x"),
        "seed": meta.get("seed"),
        "users": meta.get("concurrent_users"),
        "report_n": len(rep),
        "report_p50_ms": pct(rep, 50),
        "report_p99_ms": pct(rep, 99),
        "report_mean_ms": float(np.mean(rep)) if rep else math.nan,
        "presence_n": len(p_lat),
        "presence_p50_ms": pct(p_lat, 50),
        "presence_p99_ms": pct(p_lat, 99),
        "presence_writes_per_s": committed_in_window / span_s if span_s == span_s and span_s > 0 else math.nan,
        "presence_ignored": ignored_in_window,
        "converge_p50_ms": pct(spread_ms, 50),
        "converge_p99_ms": pct(spread_ms, 99),
        "converge_max_ms": max(spread_ms) if spread_ms else math.nan,
        "entries_on_all_three": len(common),
        "entries_missing_somewhere": len(every) - len(common),
        "outcome_mismatches": mismatched,
        "discovery_n": len(disc_us),
        "discovery_p50_ms": pct(disc_us, 50),
        "discovery_p99_ms": pct(disc_us, 99),
        "discovery_cached": disc_cached,
        "rss_max_mb": rss_max_mb,
        "rss_growth_mb_per_min": max(growth) if growth else math.nan,
        "log_entries_per_s": log_rate,
        "silences": len(silences),
        "committed_during_silence": during_silence,
    }


def ci95(v):
    v = [x for x in v if x == x]
    if not v:
        return math.nan, math.nan
    m = float(np.mean(v))
    if len(v) < 2:
        return m, math.nan
    half = stats.t.ppf(0.975, len(v) - 1) * float(np.std(v, ddof=1)) / math.sqrt(len(v))
    return m, half


COLUMNS = [
    ("report_p50_ms", "incident p50 (ms)"),
    ("report_p99_ms", "incident p99 (ms)"),
    ("presence_writes_per_s", "presence writes/s"),
    ("presence_p50_ms", "presence write p50 (ms)"),
    ("presence_p99_ms", "presence write p99 (ms)"),
    ("converge_p50_ms", "convergence p50 (ms)"),
    ("converge_p99_ms", "convergence p99 (ms)"),
    ("discovery_p50_ms", "discovery p50 (ms)"),
    ("discovery_p99_ms", "discovery p99 (ms)"),
    ("log_entries_per_s", "log entries/s"),
    ("rss_max_mb", "node RSS max (MB)"),
    ("rss_growth_mb_per_min", "node RSS growth (MB/min)"),
]


def summarise(rows: list[dict]) -> list[dict]:
    groups: dict[tuple, list[dict]] = defaultdict(list)
    for r in rows:
        groups[(r["series"], r["x"], r["label"])].append(r)
    out = []
    for (series, x, label), rs in sorted(groups.items(), key=lambda g: (str(g[0][0]), g[0][1] or 0)):
        s = {"series": series, "x": x, "label": label, "seeds": len(rs)}
        for key, _ in COLUMNS:
            s[key] = ci95([r[key] for r in rs])
        s["mismatches"] = sum(r["outcome_mismatches"] for r in rs)
        s["missing"] = sum(r["entries_missing_somewhere"] for r in rs)
        s["entries"] = sum(r["entries_on_all_three"] for r in rs)
        s["report_n"] = sum(r["report_n"] for r in rs)
        s["presence_n"] = sum(r["presence_n"] for r in rs)
        s["during_silence"] = sum(r["committed_during_silence"] for r in rs)
        s["ignored"] = sum(r["presence_ignored"] for r in rs)
        s["converge_max_ms"] = max((r["converge_max_ms"] for r in rs if r["converge_max_ms"] == r["converge_max_ms"]), default=math.nan)
        out.append(s)
    return out


def fmt(mh):
    m, h = mh
    if m != m:
        return "-"
    return f"{m:.1f}" if h != h else f"{m:.1f} ± {h:.1f}"


def write_outputs(rows: list[dict], summary: list[dict], out: Path) -> None:
    out.mkdir(parents=True, exist_ok=True)
    keys = list(rows[0].keys()) if rows else []
    with open(out / "presence-runs.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(keys)
        for r in rows:
            w.writerow([r[k] for k in keys])
    lines = [
        "# Presence: cost, convergence and agreement (workstream A, DL-086)",
        "",
        "Means over seeds with 95% Student-t intervals. Latencies are client-measured, in the",
        "measured window. Convergence: first to last node applying a committed presence entry.",
        "",
        "| series | users | seeds | " + " | ".join(name for _, name in COLUMNS) + " |",
        "|---|---|---|" + "---|" * len(COLUMNS),
    ]
    for s in summary:
        lines.append(
            f"| {s['series']} | {s['x']} | {s['seeds']} | "
            + " | ".join(fmt(s[k]) for k, _ in COLUMNS)
            + " |"
        )
    lines += [
        "",
        "| series | users | incident replies | presence replies | entries on all three nodes | missing on a node | outcome mismatches | ignored writes | max convergence (ms) | committed during silences |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    for s in summary:
        lines.append(
            f"| {s['series']} | {s['x']} | {s['report_n']} | {s['presence_n']} | {s['entries']} | "
            f"{s['missing']} | {s['mismatches']} | {s['ignored']} | {s['converge_max_ms']:.0f} | {s['during_silence']} |"
        )
    (out / "presence.md").write_text("\n".join(lines) + "\n")

    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return
    base = [s for s in summary if s["series"] == "presence"]
    if not base:
        return
    fig, ax = plt.subplots(figsize=(6.4, 4))
    xs = [s["x"] for s in base]
    for key, name, colour in (
        ("report_p50_ms", "incident p50", "#2a6fdb"),
        ("report_p99_ms", "incident p99", "#e8590c"),
        ("presence_p99_ms", "presence write p99", "#2b8a3e"),
    ):
        m = [s[key][0] for s in base]
        h = [0 if s[key][1] != s[key][1] else s[key][1] for s in base]
        ax.errorbar(xs, m, yerr=h, marker="o", capsize=3, label=name, color=colour)
    ax.set_xlabel("users in the directory (each refreshes every 10 s)")
    ax.set_ylabel("latency (ms)")
    ax.set_title("Incident and presence latency as the directory grows")
    ax.grid(alpha=0.3)
    ax.legend()
    fig.tight_layout()
    fig.savefig(out / "presence-latency.png", dpi=150)
    plt.close(fig)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("raw", type=Path, help="folder of run folders (or one run folder)")
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args(argv)
    runs = [a.raw] if (a.raw / "meta.json").exists() else sorted(p for p in a.raw.iterdir() if p.is_dir())
    rows = [r for r in (analyse_run(p) for p in runs) if r]
    if not rows:
        print(f"no runs under {a.raw}", file=sys.stderr)
        return 1
    summary = summarise(rows)
    write_outputs(rows, summary, a.out)
    print((a.out / "presence.md").read_text())
    return 0


if __name__ == "__main__":
    sys.exit(main())
