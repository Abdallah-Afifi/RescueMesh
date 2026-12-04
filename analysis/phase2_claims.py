"""Claims and conflicts (Phase 2, workstream D; design log DL-089).

    python analysis/phase2_claims.py results/raw/conflict --out results/summary/conflict

Reads, per run, the events of every client process (`client*-<p>.jsonl`):

- `lease_claim` for every answered claim, renewal, release and resolution
  (`op`, `outcome`, `speculative`, `version_changed`, `latency_us`,
  `phase`, `reason`, `lease`, `other`, `claimed_at_ms`, `expires_at_ms`);
- `lease_resolved` when an owner resolved a pair (`keep`, `drop`,
  `reconciling_ms`);

and the nodes' `replan` events (`cloud*-node.jsonl`), each a plan the
coordinator rejected as stale (invariant I3).

Conflicts by type, for claims of resources and tasks:

- `online_granted`: an online claim granted;
- `online_race_refused`: an online claim refused because another claim held
  the item (the first committed claim won);
- `online_not_claimable`: refused for another reason (the incident is no
  longer open, the item expired, or the planner gave up re-planning);
- `speculative_auto`: a claim made offline, granted on reconnection although
  its item changed meanwhile (reconciled automatically);
- `speculative_unchanged`: granted, the item unchanged;
- `speculative_reconciling`: moved its item into `Reconciling`;
- `speculative_refused`: refused on reconnection.

Online claims count if made in the measured phase; speculative ones if
replayed after the measured window began. Also: claim latency (online claims,
measured phase), stale-version rejections of claims, and time in
`Reconciling`: from the later claim's commit to the owner's resolution, or,
for a pair the owner did not resolve, to the earlier expiry of its leases (an
upper bound: a release may have ended it sooner). Per configuration: means
over seeds with Student-t 95% intervals. Writes conflict.md, conflict-runs.csv
and conflict.png into --out.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections import defaultdict
from pathlib import Path

import numpy as np
from scipy import stats

CLAIM_OPS = ("claim_resource", "claim_task")
RACE_REASONS = ("units not available", "the task is already claimed")
TYPES = ["online_granted", "online_race_refused", "online_not_claimable", "speculative_auto",
         "speculative_unchanged", "speculative_reconciling", "speculative_refused"]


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


def classify(e: dict) -> str | None:
    """The conflict type of one answered claim, or None if not a claim."""
    if e.get("op") not in CLAIM_OPS:
        return None
    out = e.get("outcome")
    if not e.get("speculative"):
        if out == "claimed":
            return "online_granted"
        return "online_race_refused" if e.get("reason") in RACE_REASONS else "online_not_claimable"
    if out == "reconciling":
        return "speculative_reconciling"
    if out == "claimed":
        return "speculative_auto" if e.get("version_changed") else "speculative_unchanged"
    return "speculative_refused"


def analyse_run(run: Path) -> dict | None:
    meta_path = run / "meta.json"
    meta = json.loads(meta_path.read_text()) if meta_path.exists() else {}
    window = [math.inf, -math.inf]
    claims, resolved = [], {}
    for f in sorted(run.glob("client*-*.jsonl")):
        if f.name.endswith(("frontend.jsonl", ".outbox.jsonl")):
            continue
        for e in events(f):
            k = e.get("kind")
            if k == "client_send" and e.get("phase") == "measure":
                window[0] = min(window[0], e["ts_ns"])
                window[1] = max(window[1], e["ts_ns"])
            elif k == "lease_claim":
                claims.append(e)
            elif k == "lease_resolved":
                for side in ("keep", "drop"):
                    resolved[e.get(side)] = e
    if window[0] == math.inf:
        return None
    counted, online_ids = [], set()
    types: dict[str, int] = defaultdict(int)
    latency = []
    for e in claims:
        t = classify(e)
        if t is None:
            continue
        if t.startswith("online"):
            if e.get("phase") != "measure":
                continue
            online_ids.add(e.get("req"))
            latency.append(e.get("latency_us", 0) / 1000)
        elif e.get("ts_ns", 0) < window[0]:
            continue
        types[t] += 1
        counted.append((t, e))
    # Time in Reconciling, per pair formed by a counted speculative claim.
    in_rec, in_rec_resolved, by_owner = [], [], 0
    for t, e in counted:
        if t != "speculative_reconciling":
            continue
        r = resolved.get(e.get("req")) or resolved.get(e.get("other"))
        if r is not None:
            in_rec.append(r.get("reconciling_ms", 0))
            in_rec_resolved.append(r.get("reconciling_ms", 0))
            by_owner += 1
        elif e.get("expires_at_ms") and e.get("claimed_at_ms"):
            # The later lease never outlives the earlier: it ends the pair.
            in_rec.append(e["expires_at_ms"] - e["claimed_at_ms"])
    # Stale-version rejections of the counted online claims.
    stale = defaultdict(int)
    for f in sorted(run.glob("cloud*-node.jsonl")):
        for e in events(f):
            if e.get("kind") == "replan" and e.get("req") in online_ids:
                stale[e["req"]] += 1
    online = sum(v for k, v in types.items() if k.startswith("online"))
    speculative = sum(v for k, v in types.items() if k.startswith("speculative"))
    return {
        "run": run.name,
        "label": meta.get("label", run.name),
        "series": meta.get("series", "conflict"),
        "x": meta.get("x"),
        "x_name": meta.get("x_name", "x"),
        "seed": meta.get("seed"),
        "online": online,
        "speculative": speculative,
        **{t: types.get(t, 0) for t in TYPES},
        "race_refused_share": types.get("online_race_refused", 0) / online if online else math.nan,
        "reconciling_share": types.get("speculative_reconciling", 0) / speculative if speculative else math.nan,
        "claim_ms_p50": pct(latency, 50),
        "claim_ms_p95": pct(latency, 95),
        "stale_rejections": sum(stale.values()),
        "stale_per_claim": sum(stale.values()) / online if online else math.nan,
        "claims_rejected_stale_share": len(stale) / online if online else math.nan,
        "pairs": len(in_rec),
        "pairs_resolved_by_owner": by_owner,
        "reconciling_ms_p50": pct(in_rec, 50),
        "reconciling_ms_p95": pct(in_rec, 95),
        "resolved_ms_p50": pct(in_rec_resolved, 50),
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
    ("race_refused_share", "online refused by a race (share)"),
    ("reconciling_share", "speculative into Reconciling (share)"),
    ("claim_ms_p50", "claim latency p50 (ms)"),
    ("claim_ms_p95", "claim latency p95 (ms)"),
    ("stale_per_claim", "stale rejections / claim"),
    ("reconciling_ms_p50", "time in Reconciling p50 (ms)"),
    ("resolved_ms_p50", "owner resolution p50 (ms)"),
]
TOTALS = ["online", "speculative", *TYPES, "stale_rejections", "pairs", "pairs_resolved_by_owner"]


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


def fmt(mh, digits=1):
    m, h = mh
    if m != m:
        return "-"
    if abs(m) < 1 and digits == 1:
        digits = 3
    return f"{m:.{digits}f}" if h != h else f"{m:.{digits}f} ± {h:.{digits}f}"


def write_outputs(rows, summary, out: Path):
    out.mkdir(parents=True, exist_ok=True)
    keys = list(rows[0].keys())
    with open(out / "conflict-runs.csv", "w") as f:
        f.write(",".join(keys) + "\n")
        for r in rows:
            f.write(",".join(str(r[k]) for k in keys) + "\n")
    lines = [
        "# Claims and conflicts (workstream D, DL-089)",
        "",
        "Means over seeds with 95% Student-t intervals. Time in Reconciling: to the owner's",
        "resolution, or to the pair's expiry when the owner did not resolve it (an upper bound).",
        "",
        "| series | x | seeds | " + " | ".join(n for _, n in COLUMNS) + " |",
        "|---|---|---|" + "---|" * len(COLUMNS),
    ]
    for s in summary:
        lines.append(f"| {s['series']} | {s['x']} | {s['seeds']} | " + " | ".join(fmt(s[k]) for k, _ in COLUMNS) + " |")
    lines += ["", "Conflicts by type, summed over seeds:", "",
              "| series | x | " + " | ".join(TOTALS) + " |", "|---|---|" + "---|" * len(TOTALS)]
    for s in summary:
        lines.append(f"| {s['series']} | {s['x']} | " + " | ".join(str(s[k]) for k in TOTALS) + " |")
    (out / "conflict.md").write_text("\n".join(lines) + "\n")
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
    fig, axes = plt.subplots(2, len(by_series), figsize=(5.2 * len(by_series), 7.5), squeeze=False)
    for col, (series, ss) in enumerate(sorted(by_series.items())):
        ss.sort(key=lambda s: s["x"])
        xs = [s["x"] for s in ss]
        top, bottom = axes[0][col], axes[1][col]
        for key, name in (("race_refused_share", "online claims refused by a race"),
                          ("reconciling_share", "speculative claims into Reconciling")):
            m = [s[key][0] for s in ss]
            h = [0 if s[key][1] != s[key][1] else s[key][1] for s in ss]
            top.errorbar(xs, m, yerr=h, marker="o", capsize=3, label=name)
        top.set_ylabel("share of claims")
        top.set_title(series)
        top.grid(alpha=0.3)
        top.legend(fontsize=8)
        for key, name in (("claim_ms_p50", "claim latency p50"), ("claim_ms_p95", "claim latency p95")):
            m = [s[key][0] for s in ss]
            h = [0 if s[key][1] != s[key][1] else s[key][1] for s in ss]
            bottom.errorbar(xs, m, yerr=h, marker="o", capsize=3, label=name)
        bottom.set_xlabel(ss[0]["x_name"])
        bottom.set_ylabel("ms")
        bottom.grid(alpha=0.3)
        bottom.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(out / "conflict.png", dpi=150)
    plt.close(fig)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("raw", type=Path, help="folder of run folders (or one run folder)")
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args(argv)
    runs = [a.raw] if any(a.raw.glob("client*-[0-9]*.jsonl")) else sorted(p for p in a.raw.iterdir() if p.is_dir())
    rows = [r for r in (analyse_run(p) for p in runs) if r and (r["online"] or r["speculative"])]
    if not rows:
        print(f"no claims under {a.raw}", file=sys.stderr)
        return 1
    summary = summarise(rows)
    write_outputs(rows, summary, a.out)
    print((a.out / "conflict.md").read_text())
    return 0


if __name__ == "__main__":
    sys.exit(main())
