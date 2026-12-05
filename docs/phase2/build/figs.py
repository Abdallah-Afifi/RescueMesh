"""Report diagrams (matplotlib). Writes PNGs into ../figs/."""
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "figs")
os.makedirs(OUT, exist_ok=True)
plt.rcParams["font.family"] = "DejaVu Sans"

CLOUD = "#E8F0FB"
CLOUD_E = "#3A6EA5"
CLIENT = "#EAF6EC"
CLIENT_E = "#3C8D4F"
PROC = "#FFFFFF"
NOTE = "#FFF6DA"
NOTE_E = "#B08900"
GREY = "#555555"


def box(ax, x, y, w, h, fc, ec, title=None, lines=(), fs=9, tfs=10, lw=1.4, round_=0.012, align="left", lh=0.026, center=False):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle=f"round,pad=0,rounding_size={round_}",
                                fc=fc, ec=ec, lw=lw))
    if center:
        ax.text(x + w / 2, y + h / 2, "\n".join(lines), ha="center", va="center", fontsize=fs, color="#222")
        return
    ty = y + h - 0.018
    if title:
        ax.text(x + w / 2, ty, title, ha="center", va="top", fontsize=tfs, fontweight="bold", color="#111")
        ty -= lh * 1.35
    for ln in lines:
        if align == "left":
            ax.text(x + 0.01, ty, ln, ha="left", va="top", fontsize=fs, color="#222")
        else:
            ax.text(x + w / 2, ty, ln, ha="center", va="top", fontsize=fs, color="#222")
        ty -= lh


def arrow(ax, p, q, text=None, color=GREY, both=False, fs=8.5, style="-|>", ls="-", rad=0.0, toff=(0, 0), tha="center"):
    a = FancyArrowPatch(p, q, arrowstyle=("<|-|>" if both else style), mutation_scale=12, color=color,
                        lw=1.3, linestyle=ls, connectionstyle=f"arc3,rad={rad}")
    ax.add_patch(a)
    if text:
        mx, my = (p[0] + q[0]) / 2 + toff[0], (p[1] + q[1]) / 2 + toff[1]
        ax.text(mx, my, text, ha=tha, va="center", fontsize=fs, color=color,
                bbox=dict(fc="white", ec="none", pad=1.2))


def canvas(w, h):
    fig = plt.figure(figsize=(w, h), dpi=200)
    ax = fig.add_axes([0, 0, 1, 1])
    ax.set_xlim(0, w / h * 1.0 if False else 1)
    ax.set_ylim(0, 1)
    ax.axis("off")
    return fig, ax


def save(fig, name):
    fig.savefig(os.path.join(OUT, name), dpi=200, facecolor="white")
    plt.close(fig)


# ---------------------------------------------------------------- 4.1
def fig_architecture():
    fig, ax = canvas(10, 7.4)
    ax.text(0.5, 0.985, "RescueMesh Phase 2: high-level architecture", ha="center", va="top",
            fontsize=13, fontweight="bold")
    # cloud
    ax.add_patch(FancyBboxPatch((0.02, 0.56), 0.96, 0.38, boxstyle="round,pad=0,rounding_size=0.015",
                                fc="#F6F9FE", ec=CLOUD_E, lw=1.2, ls="--"))
    ax.text(0.035, 0.93, "Cloud: three peer nodes (rm-node)", fontsize=10.5, fontweight="bold", color=CLOUD_E, va="top")
    node_lines = [
        "replication core: log, election, views",
        "MWBE executor selection",
        "planning pool:",
        "   WithPresence(IncidentPlanner)",
        "replicated state: incident::State",
        "   (incidents, resources, assignments, leases)",
        "   + directory::Directory (presence)",
        "operator channel (rm-ctl)",
    ]
    xs = [0.04, 0.365, 0.69]
    for k, x in enumerate(xs):
        box(ax, x, 0.575, 0.27, 0.30, CLOUD, CLOUD_E, f"Node {k + 1}", node_lines, fs=8.0, lh=0.031)
    arrow(ax, (0.31, 0.74), (0.365, 0.74), both=True, color=CLOUD_E)
    arrow(ax, (0.635, 0.74), (0.69, 0.74), both=True, color=CLOUD_E)
    ax.text(0.97, 0.93, "node ↔ node: UDP heartbeats with load scores;\nTCP log replication (Propose / Append / Ack)",
            ha="right", va="top", fontsize=8.3, color=CLOUD_E)

    # clients
    ax.add_patch(FancyBboxPatch((0.02, 0.04), 0.96, 0.42, boxstyle="round,pad=0,rounding_size=0.015",
                                fc="#F7FBF7", ec=CLIENT_E, lw=1.2, ls="--"))
    ax.text(0.035, 0.452, "Clients: three machines, each an rm-loadgen frontend with K worker processes",
            fontsize=10.5, fontweight="bold", color=CLIENT_E, va="top")
    proc_lines = [
        "M simulated users (tasks)",
        "client middleware: multicast to",
        "   all 3 nodes, retries, request ids",
        "offline manager: switch, outbox,",
        "   cache of the cloud's state",
        "peer listener (PeerNode, one TCP port)",
        "presence agent: register, refresh",
    ]
    for k, x in enumerate(xs):
        ax.add_patch(FancyBboxPatch((x - 0.005, 0.06), 0.28, 0.355, boxstyle="round,pad=0,rounding_size=0.012",
                                    fc=CLIENT, ec=CLIENT_E, lw=1.1))
        ax.text(x + 0.135, 0.405, f"Client machine {k + 1}", ha="center", va="top", fontsize=9.5, fontweight="bold")
        box(ax, x + 0.012, 0.072, 0.245, 0.305, PROC, CLIENT_E, "worker process (× K)", proc_lines, fs=7.9, tfs=9, lh=0.034)
    # requests
    for x in xs:
        arrow(ax, (x + 0.135, 0.42), (x + 0.135, 0.575), color="#7A4FA0", both=True)
    ax.text(0.5, 0.505, "requests multicast to all 3 nodes, replies from the executor (TCP 7000): incidents, offers,\n"
            "claims, presence writes, discovery queries, ChangesSince catch-up reads",
            ha="center", va="center", fontsize=8.5, color="#7A4FA0", bbox=dict(fc="white", ec="none", pad=1))
    # p2p
    arrow(ax, (0.305, 0.15), (0.377, 0.15), both=True, color="#C0392B")
    arrow(ax, (0.63, 0.15), (0.702, 0.15), both=True, color="#C0392B")
    ax.text(0.5, 0.008, "direct P2P between peer listeners (TCP): incident summaries, resource offers, assignment updates,"
            " acknowledgments — the cloud is not on this path", ha="center", va="bottom", fontsize=8.5, color="#C0392B")
    save(fig, "fig4_1_architecture.png")


# ---------------------------------------------------------------- 4.2
def fig_request_path():
    fig, ax = canvas(10, 7.4)
    ax.text(0.5, 0.988, "Component interaction: one state-changing request", ha="center", va="top",
            fontsize=13, fontweight="bold")
    lanes = [("Client process", 0.09), ("Node 1\n(rank-1: executor)", 0.33), ("Node 2\n(coordinator)", 0.58),
             ("Node 3\n(follower)", 0.83)]
    top, bot = 0.905, 0.06
    for name, x in lanes:
        box(ax, x - 0.09, top - 0.02, 0.18, 0.065, "#F3F3F3", "#666", None, name.split("\n"), fs=9, center=True)
        ax.plot([x, x], [bot, top - 0.02], color="#999", lw=1, ls=(0, (4, 3)))
    X = {n: x for n, x in lanes}
    c, e, co, f = (l[1] for l in lanes)
    y = 0.82
    step = 0.078

    def msg(y, a, b, label, n, color=GREY, ls="-"):
        arrow(ax, (a, y), (b, y), color=color, ls=ls)
        ax.text((a + b) / 2, y + 0.012, label, ha="center", va="bottom", fontsize=8.3, color="#222")
        ax.text(a + (0.012 if b > a else -0.012), y, str(n), ha="center", va="center", fontsize=7.5, color="white",
                bbox=dict(boxstyle="circle,pad=0.18", fc="#333", ec="none"))

    def note(y, x0, x1, text, n=None):
        ax.add_patch(FancyBboxPatch((x0, y - 0.022), x1 - x0, 0.044, boxstyle="round,pad=0,rounding_size=0.006",
                                    fc=NOTE, ec=NOTE_E, lw=0.9))
        ax.text((x0 + x1) / 2 + (0.012 if n else 0), y, text, ha="center", va="center", fontsize=8.2)
        if n:
            ax.text(x0 + 0.012, y, str(n), ha="center", va="center", fontsize=7.5, color="white",
                    bbox=dict(boxstyle="circle,pad=0.18", fc="#333", ec="none"))

    msg(y, c, e, "request (req id = client, incarnation, seq) multicast to all 3 nodes", 1, color="#7A4FA0")
    arrow(ax, (c, y - 0.006), (co, y - 0.006), color="#7A4FA0", ls=(0, (2, 2)))
    arrow(ax, (c, y - 0.012), (f, y - 0.012), color="#7A4FA0", ls=(0, (2, 2)))
    y -= step
    note(y, e - 0.08, f + 0.08, "every node ranks the nodes with MWBE from the load scores on heartbeats; the same ranking everywhere", 2)
    y -= step
    msg(y, e, co, "CLAIM (rank-1 node takes the request; others step back)", 3)
    arrow(ax, (e, y - 0.008), (f, y - 0.008), color=GREY, ls=(0, (2, 2)))
    y -= step
    note(y, e - 0.10, co + 0.02, "plan on a copy-on-write snapshot: incident planner,\ndirectory branch (presence) or claims", 4)
    y -= step
    msg(y, e, co, "PROPOSE(writes, read set with versions)", 5)
    y -= step
    note(y, co - 0.19, co + 0.19, "I1: request id already committed? → return the old result\nI3: read versions still current? else stale → planned again", 6)
    y -= step
    msg(y, co, f, "APPEND entry seq s", 7)
    arrow(ax, (co, y - 0.01), (e, y - 0.01), color=GREY)
    y -= step
    msg(y, f, co, "ACK (2 of 3 hold s: committed)", 8, ls=(0, (3, 2)))
    y -= step
    note(y, e - 0.08, f + 0.08, "every node applies s in log order: incident state, leases, directory, change index", 9)
    y -= step
    msg(y, e, c, "reply from the committed entry", 10, color="#7A4FA0", ls=(0, (3, 2)))
    ax.text((c + e) / 2, y - 0.03, "Planned / Accepted / Claimed /\nReconciling / Refused / Committed", ha="center", va="top", fontsize=8.0, color="#444")
    save(fig, "fig4_2_request_path.png")


# ---------------------------------------------------------------- 4.3
def fig_deployment():
    fig, ax = canvas(10, 6.2)
    ax.text(0.5, 0.985, "Deployment and process/node model", ha="center", va="top", fontsize=13, fontweight="bold")
    for k in range(3):
        x = 0.04 + k * 0.32
        box(ax, x, 0.66, 0.28, 0.22, CLOUD, CLOUD_E, f"cloud{k + 1}",
            ["rm-node (one process)", "TCP 7000: clients, log, rm-ctl", "UDP 7100: heartbeats", "event log (JSON lines)"],
            fs=9, lh=0.034)
        box(ax, x, 0.20, 0.28, 0.29, CLIENT, CLIENT_E, f"client{k + 1}",
            ["rm-loadgen frontend", "K worker processes; each worker:", "  M simulated users", "  one peer listener (TCP, ephemeral port)",
             "  offline manager + outbox file", "  event log + summary"], fs=9, lh=0.034)
    for k in range(3):
        x = 0.18 + k * 0.32
        for j in range(3):
            x2 = 0.18 + j * 0.32
            ax.plot([x, x2], [0.49, 0.66], color="#7A4FA0", lw=0.7, alpha=0.6)
    ax.text(0.5, 0.575, "every worker multicasts to all three nodes", ha="center", fontsize=8.8, color="#7A4FA0",
            bbox=dict(fc="white", ec="none", pad=1))
    arrow(ax, (0.32, 0.30), (0.36, 0.30), both=True, color="#C0392B")
    arrow(ax, (0.64, 0.30), (0.68, 0.30), both=True, color="#C0392B")
    ax.text(0.5, 0.165, "peer listeners ↔ peer listeners (direct P2P)", ha="center", fontsize=8.8, color="#C0392B")
    arrow(ax, (0.32, 0.77), (0.36, 0.77), both=True, color=CLOUD_E)
    arrow(ax, (0.64, 0.77), (0.68, 0.77), both=True, color=CLOUD_E)
    box(ax, 0.30, 0.045, 0.40, 0.07, NOTE, NOTE_E, None,
        ["controller: run_sweep.py, rm-ctl, demo.sh, analysis"], fs=9, center=True)
    ax.text(0.5, 0.005, "Lab: six machines on one subnet, about 3 ms round trip. Experiments ran in an emulated lab of six containers reproducing it.",
            ha="center", va="bottom", fontsize=8.3, color="#444")
    save(fig, "fig4_3_deployment.png")


# ---------------------------------------------------------------- 8.1
def fig_offline():
    fig, ax = canvas(10, 9.0)
    ax.text(0.5, 0.988, "Offline-to-online workflow of one client process", ha="center", va="top",
            fontsize=13, fontweight="bold")
    lanes = [("User tasks", 0.08), ("Client middleware\n(offline manager)", 0.28), ("Outbox / cache", 0.48),
             ("Cloud nodes", 0.69), ("Peer processes", 0.90)]
    top, bot = 0.905, 0.02
    for name, x in lanes:
        box(ax, x - 0.085, top - 0.02, 0.17, 0.06, "#F3F3F3", "#666", None, name.split("\n"), fs=8.8, center=True)
        ax.plot([x, x], [bot, top - 0.02], color="#999", lw=1, ls=(0, (4, 3)))
    u, m, o, c, p = (l[1] for l in lanes)
    step = 0.066
    y = 0.835

    def num(x, y, n):
        ax.text(x, y, str(n), ha="center", va="center", fontsize=7.5, color="white",
                bbox=dict(boxstyle="circle,pad=0.18", fc="#333", ec="none"))

    def msg(y, a, b, label, n=None, color=GREY, ls="-"):
        arrow(ax, (a, y), (b, y), color=color, ls=ls)
        ax.text((a + b) / 2, y + 0.01, label, ha="center", va="bottom", fontsize=8.0, color="#222")
        if n:
            num(a + (0.012 if b > a else -0.012), y, n)

    def note(y, x0, x1, text, n=None, fc=NOTE, ec=NOTE_E, h=0.044):
        ax.add_patch(FancyBboxPatch((x0, y - h / 2), x1 - x0, h, boxstyle="round,pad=0,rounding_size=0.006",
                                    fc=fc, ec=ec, lw=0.9))
        ax.text((x0 + x1) / 2 + (0.012 if n else 0), y, text, ha="center", va="center", fontsize=8.0)
        if n:
            num(x0 + 0.012, y, n)

    note(y, m - 0.09, p + 0.08, "link DOWN (offline switch): cloud and peer traffic dropped in both directions", 1,
         fc="#FDE8E8", ec="#C0392B")
    y -= step
    msg(y, u, m, "write (report, offer, update, claim)", 2)
    y -= 0.03
    msg(y, m, o, "queued under its own request id; appended to outbox.jsonl")
    y -= 0.045
    msg(y, u, m, "read")
    y -= 0.03
    msg(y, m, o, "answered from the cache if it holds the item", ls=(0, (3, 2)))
    y -= step
    note(y, c - 0.03, p + 0.08, "no acks: peers mark the process Down\nand hold its updates (≤ R = 32 per addressee)", 3)
    y -= step
    note(y, m - 0.09, o + 0.09, "link UP → Reconnecting (still not Online)", 4, fc="#E8F5E9", ec=CLIENT_E)
    y -= step
    msg(y, m, c, "ChangesSince(zones, after = cache upto), paged", 5)
    y -= 0.03
    msg(y, c, o, "committed changes → cache updated to upto", ls=(0, (3, 2)))
    y -= step
    note(y, m - 0.09, o + 0.09, "concurrent_update: queued writes whose target changed", 6)
    y -= step
    msg(y, o, c, "replay the outbox in order, original request ids (I1: idempotent)", 7)
    y -= 0.035
    ax.text((o + c) / 2, y, "obsolete entries dropped; speculative claims → granted, Reconciling or refused",
            ha="center", va="center", fontsize=7.8, color="#444")
    y -= step * 0.8
    note(y, m - 0.09, o + 0.09, "outbox empty: link ONLINE", 8, fc="#E8F5E9", ec=CLIENT_E)
    y -= 0.05
    msg(y, m, p, "hello to every known peer")
    y -= step * 0.75
    msg(y, p, m, "held updates delivered as Pending (oldest first), then live traffic", 9, color="#C0392B",
        ls=(0, (3, 2)))
    y -= step
    msg(y, m, c, "ChangesSince again (own replays and anything new)", 10)
    save(fig, "fig8_1_offline_sequence.png")


if __name__ == "__main__":
    fig_architecture()
    fig_request_path()
    fig_deployment()
    fig_offline()
    print("ok")
