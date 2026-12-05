"""Peer dissemination in the lab (Phase 2, workstream B; design log DL-088, DL-091).

    python analysis/phase2_p2p.py results/raw/p2p --out results/summary/p2p-lab

Reads, per run, every client process's events (`client<m>-<p>.jsonl`), as the
peer layer logs them (`crates/peer/src/node.rs`) and `rm-loadgen --p2p` adds:

- `p2p_send` at the origin: `update`, `zone`, `payload`, `targets` (peer
  processes sent to), `held` (processes it was held for), `sent_at_ms`;
- `p2p_recv` at a receiver: `update`, `outcome` (delivered / duplicate /
  obsolete / expired), `hop`, `latency_ms`, `pending`;
- `p2p_forward`: `update`, `targets`;
- `pending_held`, `pending_dropped`, `pending_delivered`;
- `p2p_zones` every 5 s: the zones a process's users follow;
- `resource_sample` every second: the peer layer's counters (`scope` peer,
  `bytes_tx`), the client's bytes to the cloud (`net_tx_bytes`);

and the nodes' `resource_sample` (`scope` node): bytes received
(`net_rx_bytes`) and client requests received (`client_reqs`).

For updates published in the measured window (first to last measured client
send), against the processes that followed the update's zone when it was
published (their latest `p2p_zones` before it), the origin's process left out:

- delivery ratio, and the share of updates delivered to every follower;
- delivery latency, from the origin's send (after the commit and the
  discovery read) to the receipt, on the two machines' clocks (one host
  clock in the emulated lab; NTP-synchronised in the real lab), for live
  deliveries and, apart, for updates delivered after being held;
- copies received per update and per delivery, the duplicate rate, the mean
  and largest hop count, and updates a process delivered more than once
  (B's "done when": none, and no hop past `h`);
- pending updates held, delivered and dropped;
- over the window, bytes sent between peers and bytes the nodes received,
  per second and per client request. A run without the peer layer is the
  baseline: if peer payloads passed through the cloud, the nodes' bytes per
  client request would grow with the peer bytes.

Per configuration: means over seeds with Student-t 95% intervals. Writes
p2p.md, p2p-runs.csv and p2p.png into --out.
"""

from __future__ import annotations

import argparse
import csv
import bisect
import json
import math
import re
import sys
from collections import defaultdict
from pathlib import Path

import numpy as np
from scipy import stats

PROC_RE = re.compile(r"client(\d+)-(\d+)\.jsonl$")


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


def window_delta(samples: list[tuple[int, dict]], key: str, window) -> float:
    """Growth of a cumulative counter between the first and the last sample
    inside the window (0 with fewer than two)."""
    inside = [(t, e.get(key, 0)) for t, e in samples if window[0] <= t <= window[1]]
    if len(inside) < 2:
        return 0.0
    inside.sort()
    return float(inside[-1][1] - inside[0][1])


def analyse_run(run: Path) -> dict | None:
    meta_path = run / "meta.json"
    meta = json.loads(meta_path.read_text()) if meta_path.exists() else {}
    window = [math.inf, -math.inf]
    sends: dict[str, dict] = {}
    recv: dict[str, list[tuple[str, dict]]] = defaultdict(list)
    zones: dict[str, list[tuple[int, set]]] = defaultdict(list)
    peer_samples: dict[str, list] = defaultdict(list)
    client_samples: dict[str, list] = defaultdict(list)
    forwards = 0
    pending = defaultdict(int)
    procs = set()
    for f in sorted(run.glob("client*-*.jsonl")):
        m = PROC_RE.search(f.name)
        if not m:
            continue
        me = f"client{m.group(1)}.{m.group(2)}"
        procs.add(me)
        for e in events(f):
            k = e.get("kind")
            if k == "client_send" and e.get("phase") == "measure":
                window[0] = min(window[0], e["ts_ns"])
                window[1] = max(window[1], e["ts_ns"])
            elif k == "p2p_send":
                sends[e["update"]] = {**e, "proc": me}
            elif k == "p2p_recv":
                recv[e["update"]].append((me, e))
            elif k == "p2p_forward":
                forwards += 1
            elif k == "p2p_zones":
                zones[me].append((e["ts_ns"], set(e.get("zones", []))))
            elif k in ("pending_held", "pending_dropped"):
                pending[k] += 1
            elif k == "pending_delivered":
                pending[k] += e.get("updates", 0)
            elif k == "resource_sample":
                if e.get("scope") == "peer":
                    peer_samples[me].append((e["ts_ns"], e))
                elif "submitted" in e:
                    client_samples[me].append((e["ts_ns"], e))
    if window[0] == math.inf:
        return None
    node_samples: dict[str, list] = defaultdict(list)
    for f in sorted(run.glob("cloud*-node.jsonl")):
        for e in events(f):
            if e.get("kind") == "resource_sample" and e.get("scope") == "node":
                node_samples[f.name].append((e["ts_ns"], e))
    for v in zones.values():
        v.sort(key=lambda x: x[0])

    def following(proc: str, zone: int, ts: int) -> bool:
        """Whether `proc` followed `zone` at `ts`, by its latest sample then
        (its first one if it had logged none yet)."""
        v = zones.get(proc)
        if not v:
            return False
        i = bisect.bisect_right([t for t, _ in v], ts) - 1
        return zone in v[max(i, 0)][1]

    ratios, full, live_lat, pending_lat, hops = [], 0, [], [], []
    copies = dups = delivered_n = twice = counted = 0
    by_payload: dict[str, int] = defaultdict(int)
    for uid, s in sends.items():
        if not window[0] <= s["ts_ns"] <= window[1]:
            continue
        expected = {p for p in procs if p != s["proc"] and following(p, s["zone"], s["ts_ns"])}
        if not expected:
            continue
        counted += 1
        by_payload[str(s.get("payload", "?"))] += 1
        got: dict[str, int] = defaultdict(int)
        for proc, e in recv.get(uid, []):
            copies += 1
            if e.get("outcome") == "duplicate":
                dups += 1
            if e.get("outcome") == "delivered":
                got[proc] += 1
                delivered_n += 1
                (pending_lat if e.get("pending") else live_lat).append(e.get("latency_ms", 0))
                hops.append(e.get("hop", 0))
        twice += sum(1 for n in got.values() if n > 1)
        r = len(set(got) & expected) / len(expected)
        ratios.append(r)
        full += r == 1.0
    secs = (window[1] - window[0]) / 1e9 if window[1] > window[0] else math.nan
    peer_bytes = sum(window_delta(v, "bytes_tx", window) for v in peer_samples.values())
    client_cloud = sum(window_delta(v, "net_tx_bytes", window) for v in client_samples.values())
    node_rx = sum(window_delta(v, "net_rx_bytes", window) for v in node_samples.values())
    node_reqs = sum(window_delta(v, "client_reqs", window) for v in node_samples.values())
    nan = math.nan
    return {
        "run": run.name,
        "label": meta.get("label", run.name),
        "series": meta.get("series", "p2p"),
        "x": meta.get("x"),
        "x_name": meta.get("x_name", "x"),
        "seed": meta.get("seed"),
        "processes": len(procs),
        "updates": counted,
        "incident_summaries": by_payload.get("incident_summary", 0),
        "resource_offers": by_payload.get("resource_offer", 0),
        "assignment_updates": by_payload.get("assignment_update", 0),
        "acknowledgments": by_payload.get("acknowledgment", 0),
        "delivery_ratio": float(np.mean(ratios)) if ratios else nan,
        "fully_delivered": full / counted if counted else nan,
        "delivered_twice": twice,
        "latency_ms_p50": pct(live_lat, 50),
        "latency_ms_p95": pct(live_lat, 95),
        "latency_ms_p99": pct(live_lat, 99),
        "pending_latency_ms_p50": pct(pending_lat, 50),
        "pending_deliveries": len(pending_lat),
        "copies_per_update": copies / counted if counted else nan,
        "copies_per_delivery": copies / delivered_n if delivered_n else nan,
        "duplicate_rate": dups / copies if copies else nan,
        "mean_hops": float(np.mean(hops)) if hops else nan,
        "max_hop": max(hops) if hops else 0,
        "forwards": forwards,
        "pending_held": pending["pending_held"],
        "pending_delivered": pending["pending_delivered"],
        "pending_dropped": pending["pending_dropped"],
        "peer_bytes_per_s": peer_bytes / secs,
        "client_cloud_bytes_per_s": client_cloud / secs,
        "node_rx_bytes_per_s": node_rx / secs,
        "node_rx_bytes_per_client_req": node_rx / node_reqs if node_reqs else nan,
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
    ("delivery_ratio", "delivery ratio"),
    ("fully_delivered", "updates fully delivered"),
    ("latency_ms_p50", "live latency p50 (ms)"),
    ("latency_ms_p99", "live latency p99 (ms)"),
    ("pending_latency_ms_p50", "held latency p50 (ms)"),
    ("copies_per_delivery", "copies / delivery"),
    ("duplicate_rate", "duplicate rate"),
    ("mean_hops", "mean hops"),
    ("peer_bytes_per_s", "peer bytes/s"),
    ("node_rx_bytes_per_s", "node rx bytes/s"),
    ("node_rx_bytes_per_client_req", "node rx bytes / client request"),
]
TOTALS = ["updates", "incident_summaries", "resource_offers", "assignment_updates", "acknowledgments",
          "delivered_twice", "max_hop", "forwards", "pending_deliveries", "pending_held",
          "pending_delivered", "pending_dropped"]


def summarise(rows):
    groups = defaultdict(list)
    for r in rows:
        groups[(str(r["series"]), r["x"], r["label"])].append(r)
    out = []
    for (series, x, label), rs in sorted(groups.items(), key=lambda g: (g[0][0], g[0][2])):
        s = {"series": series, "x": x, "label": label, "seeds": len(rs), "x_name": rs[0]["x_name"],
             "processes": rs[0]["processes"]}
        for k, _ in COLUMNS:
            s[k] = ci95([r[k] for r in rs])
        for k in TOTALS:
            s[k] = max(r[k] for r in rs) if k == "max_hop" else sum(r[k] for r in rs)
        out.append(s)
    return out


def fmt(mh):
    m, h = mh
    if m != m:
        return "-"
    d = 3 if abs(m) < 10 else 1
    return f"{m:.{d}f}" if h != h else f"{m:.{d}f} ± {h:.{d}f}"


def write_outputs(rows, summary, out: Path):
    out.mkdir(parents=True, exist_ok=True)
    keys = list(rows[0].keys())
    with open(out / "p2p-runs.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(keys)
        for r in rows:
            w.writerow([r[k] for k in keys])
    lines = [
        "# Peer dissemination in the emulated lab (workstream B, DL-088, DL-091)",
        "",
        "Means over seeds with 95% Student-t intervals. Delivery is measured against the",
        "processes that followed the update's zone when it was published, the origin's left out.",
        "",
        "| series | configuration | processes | seeds | " + " | ".join(n for _, n in COLUMNS) + " |",
        "|---|---|---|---|" + "---|" * len(COLUMNS),
    ]
    for s in summary:
        lines.append(f"| {s['series']} | {s['label']} | {s['processes']} | {s['seeds']} | "
                     + " | ".join(fmt(s[k]) for k, _ in COLUMNS) + " |")
    lines += ["", "Totals over seeds:", "",
              "| series | configuration | " + " | ".join(TOTALS) + " |", "|---|---|" + "---|" * len(TOTALS)]
    for s in summary:
        lines.append(f"| {s['series']} | {s['label']} | " + " | ".join(str(s[k]) for k in TOTALS) + " |")
    (out / "p2p.md").write_text("\n".join(lines) + "\n")
    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return
    ss = [s for s in summary if s["delivery_ratio"][0] == s["delivery_ratio"][0]]
    if not ss:
        return
    labels = [s["label"] for s in ss]
    xs = np.arange(len(ss))
    fig, axes = plt.subplots(1, 3, figsize=(16, 4.2))
    for ax, key, name in ((axes[0], "delivery_ratio", "delivery ratio"),
                          (axes[1], "copies_per_delivery", "copies received per delivery"),
                          (axes[2], "latency_ms_p99", "live delivery latency p99 (ms)")):
        m = [s[key][0] for s in ss]
        h = [0 if s[key][1] != s[key][1] else s[key][1] for s in ss]
        ax.bar(xs, m, yerr=h, capsize=3)
        ax.set_xticks(xs)
        ax.set_xticklabels(labels, rotation=35, ha="right", fontsize=8)
        ax.set_title(name)
        ax.grid(alpha=0.3, axis="y")
    fig.tight_layout()
    fig.savefig(out / "p2p.png", dpi=150)
    plt.close(fig)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("raw", type=Path, help="folder of run folders (or one run folder)")
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args(argv)
    runs = [a.raw] if any(a.raw.glob("client*-[0-9]*.jsonl")) else sorted(p for p in a.raw.iterdir() if p.is_dir())
    rows = [r for r in (analyse_run(p) for p in runs) if r]
    if not rows:
        print(f"no runs under {a.raw}", file=sys.stderr)
        return 1
    summary = summarise(rows)
    write_outputs(rows, summary, a.out)
    print((a.out / "p2p.md").read_text())
    return 0


if __name__ == "__main__":
    sys.exit(main())
