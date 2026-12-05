#!/usr/bin/env python3
"""RescueMesh demo UI: a small web server that shows the live cluster and
runs the demo's steps, for the Phase 2 demonstration (Python 3.11+, standard
library only, no internet needed).

It is a window on the system, not part of it. It reads the nodes' status with
`rm-ctl status`, sends the same commands as `experiments/demo.sh` (rm-ctl,
rm-loadgen, demo_helper.py), and streams what they report to the browser.

    # three nodes on this machine, started by the UI (Start cluster button)
    python3 experiments/ui/server.py --local

    # the emulated lab (Docker), from the controller (lab.sh publishes port 8088)
    experiments/docker/lab.sh ctl python3 experiments/ui/server.py \\
        --machines experiments/machines.docker.toml --base-config config/docker.toml --host 0.0.0.0

    # the six lab machines without ssh: the cluster and its base load are
    # started on each machine with lab_run.py demo; the UI only attaches
    python3 experiments/ui/server.py --attach --config config/lab.toml --host 0.0.0.0

then open http://<host>:8088. The interactive steps (burst, users in the
directory, P2P exchange, offline peer, conflicting claim) run on the machine
of the UI, which must reach the nodes and have the release binaries
(cargo build --release).
"""

from __future__ import annotations

import argparse
import json
import mimetypes
import os
import queue
import signal
import subprocess
import sys
import threading
import time
import tomllib
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
STATIC = Path(__file__).resolve().parent / "static"
sys.path.insert(0, str(ROOT / "experiments"))
import run_sweep as rs  # noqa: E402

CTL = ROOT / "target/release/rm-ctl"
LOADGEN = ROOT / "target/release/rm-loadgen"
UI_RUNS = ROOT / "runs/ui"
DEMO_STATE = ROOT / "runs/demo/state.json"
# Files the Results tab may show.
SERVED = [ROOT / "results/summary", ROOT / "docs/phase2/figs"]


# ------------------------------------------------------------------ events


class Bus:
    """Fan-out of events to every connected browser (server-sent events)."""

    def __init__(self):
        self.subs: list[queue.Queue] = []
        self.lock = threading.Lock()
        self.recent: list[dict] = []  # replayed to a browser that (re)connects

    def subscribe(self) -> queue.Queue:
        q: queue.Queue = queue.Queue(maxsize=5000)
        with self.lock:
            self.subs.append(q)
            for e in self.recent:
                q.put_nowait(e)
        return q

    def unsubscribe(self, q):
        with self.lock:
            if q in self.subs:
                self.subs.remove(q)

    def publish(self, ev: dict):
        ev.setdefault("t", time.time())
        with self.lock:
            if ev.get("type") != "status":
                self.recent.append(ev)
                self.recent = self.recent[-400:]
            for q in list(self.subs):
                try:
                    q.put_nowait(ev)
                except queue.Full:
                    pass


BUS = Bus()


def log(tab: str, line: str, kind: str = "out"):
    BUS.publish({"type": "log", "tab": tab, "line": line, "kind": kind})


# ------------------------------------------------------------------ the cluster


class Cluster:
    def __init__(self, args):
        self.args = args
        self.managed = not args.attach
        self.ui_machine = args.ui_machine
        self.lock = threading.Lock()
        self.jobs: dict[int, dict] = {}
        self.next_id = 1

    # -- configuration -------------------------------------------------
    def config(self) -> str | None:
        if not self.managed:
            return self.args.config
        if DEMO_STATE.exists():
            try:
                return json.loads(DEMO_STATE.read_text()).get("config")
            except json.JSONDecodeError:
                return None
        return None

    def derived_config(self, tag: str) -> str:
        """A copy of the cluster config with its own run id and log folder,
        so a load started by the UI writes its own event logs here."""
        base = tomllib.loads(Path(self.config()).read_text())
        run_id = f"ui-{tag}-{time.strftime('%H%M%S')}"
        text = rs.dump_toml(rs.apply_overrides(base, {
            "run.run_id": run_id, "run.log_dir": str(UI_RUNS / "logs"), "inject.enabled": False,
        }))
        UI_RUNS.mkdir(parents=True, exist_ok=True)
        path = UI_RUNS / f"{run_id}.toml"
        path.write_text(text)
        return str(path)

    def helper(self) -> list[str]:
        h = [sys.executable, str(ROOT / "experiments/demo_helper.py")]
        h += ["--local"] if self.args.local else ["--machines", str(self.args.machines)]
        if self.args.base_config:
            h += ["--base-config", self.args.base_config]
        return h

    # -- status --------------------------------------------------------
    def status(self) -> list[dict]:
        cfg = self.config()
        if not cfg or not CTL.exists():
            return []
        try:
            r = subprocess.run([str(CTL), "--config", cfg, "status"], capture_output=True, text=True, timeout=4,
                               cwd=ROOT)
        except subprocess.TimeoutExpired:
            return [{"node": n, "error": "timeout"} for n in (1, 2, 3)]
        out = []
        for line in r.stdout.splitlines():
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                pass
        return out

    # -- jobs ----------------------------------------------------------
    def run(self, tab: str, title: str, cmd: list[str], env: dict | None = None, on_line=None,
            on_done=None) -> int:
        """Runs `cmd` in the background, streaming its output to the tab."""
        with self.lock:
            jid = self.next_id
            self.next_id += 1
        full_env = dict(os.environ, **(env or {}))
        proc = subprocess.Popen(cmd, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                                bufsize=1, env=full_env, start_new_session=True)
        with self.lock:
            self.jobs[jid] = {"id": jid, "tab": tab, "title": title, "proc": proc, "started": time.time()}
        BUS.publish({"type": "job", "id": jid, "tab": tab, "title": title, "state": "running"})
        log(tab, f"$ {' '.join(Path(c).name if i == 0 else c for i, c in enumerate(cmd))}", "cmd")

        def pump():
            for raw in proc.stdout:
                line = raw.rstrip("\n")
                if line.startswith("@ui "):
                    try:
                        BUS.publish({"type": "ui", "tab": tab, "job": jid, "event": json.loads(line[4:])})
                    except json.JSONDecodeError:
                        pass
                    continue
                line = line.replace("\x1b[1m", "").replace("\x1b[0m", "")
                if on_line:
                    on_line(line)
                log(tab, line)
            rc = proc.wait()
            with self.lock:
                self.jobs.pop(jid, None)
            BUS.publish({"type": "job", "id": jid, "tab": tab, "title": title,
                         "state": "done" if rc == 0 else "failed", "rc": rc})
            if on_done:
                on_done(rc)

        threading.Thread(target=pump, daemon=True).start()
        return jid

    def stop_job(self, jid: int):
        with self.lock:
            j = self.jobs.get(jid)
        if j:
            try:
                os.killpg(j["proc"].pid, signal.SIGTERM)
            except ProcessLookupError:
                pass

    def stop_jobs(self, tab: str | None = None):
        with self.lock:
            ids = [j["id"] for j in self.jobs.values() if tab is None or j["tab"] == tab]
        for jid in ids:
            self.stop_job(jid)

    def busy(self, tab: str) -> bool:
        with self.lock:
            return any(j["tab"] == tab for j in self.jobs.values())

    def loadgen(self, tag: str, extra: list[str]) -> list[str]:
        return [str(LOADGEN), "run", "--config", self.derived_config(tag), "--machine", str(self.ui_machine),
                "--mode", "open", "--seed", "7", "--drain-secs", "3", *extra]


# ------------------------------------------------------------------ actions


def need_config(c: Cluster):
    if not c.config():
        raise ValueError("no cluster yet: start it first" if c.managed else "no cluster config")


def act(c: Cluster, a: dict) -> dict:
    name = a.get("action")
    cfg = c.config()

    # ---- the cluster (managed mode: started here through demo_helper.py)
    if name in ("start", "start_auto"):
        if not c.managed:
            raise ValueError("attached to a cluster started elsewhere")
        c.stop_jobs()
        rate = float(a.get("rate", 150))
        auto = name == "start_auto"
        setup = c.helper() + ["setup"] + (["--auto-inject"] if auto else [])
        title = "Restart with automatic fault injection" if auto else "Start the cluster"

        def then_load(rc):
            if rc == 0:
                c.run("cloud", "Base load", c.helper() + ["load", "--rate", f"{rate:g}"])

        c.run("cloud", title, c.helper() + ["stop"],
              on_done=lambda _: c.run("cloud", title, setup, on_done=then_load))
        return {"ok": True}
    if name == "stop":
        c.stop_jobs()
        if c.managed:
            c.run("cloud", "Stop the cluster", c.helper() + ["stop"])
        return {"ok": True}
    if name == "base_load":
        if not c.managed:
            raise ValueError("in the lab the base load is started with lab_run.py on each client machine")
        need_config(c)
        c.run("cloud", "Base load", c.helper() + ["load", "--rate", f"{float(a.get('rate', 150)):g}"])
        return {"ok": True}

    need_config(c)
    ctl = [str(CTL), "--config", cfg]

    # ---- scenarios 1-5
    if name == "burst":
        rate, secs = float(a.get("rate", 600)), int(a.get("secs", 10))
        log("cloud", f"burst: +{rate:g} requests/s for {secs} s from the UI's machine", "say")
        c.run("cloud", "Burst", c.loadgen("burst", ["--rate", f"{rate:g}", "--processes", "2", "--users", "100",
                                                    "--warmup-secs", "0", "--duration-secs", str(secs)]))
        return {"ok": True}
    if name == "knob":
        node, threads = int(a.get("node", 2)), int(a.get("threads", 0))
        log("cloud", f"load knob on node {node}: {threads} burner threads" if threads else
            f"load knob on node {node}: off", "say")
        c.run("cloud", "Load knob", ctl + ["load", str(node), "--threads", str(threads)])
        return {"ok": True}
    if name == "silence":
        target, ms = str(a.get("target", "coordinator")), int(a.get("ms", 15000))
        log("cloud", f"silencing {target} for {ms / 1000:g} s", "say")
        c.run("cloud", "Silence", ctl + ["silence", target, "--duration-ms", str(ms)])
        return {"ok": True}

    # ---- scenario 6: discovery
    if name == "users":
        users, procs = int(a.get("users", 500)), int(a.get("processes", 2))
        c.stop_jobs("discovery")
        log("discovery", f"{users * procs} simulated users register in the directory (spread over 10 s), "
                         "refresh every 10 s and move zone about every 30 s", "say")
        c.run("discovery", "Users", c.loadgen("presence", [
            "--rate", "20", "--processes", str(procs), "--users", str(users), "--warmup-secs", "10",
            "--duration-secs", "0", "--presence", *rs.DEMO_PRESENCE_FLAGS]))
        return {"ok": True}
    if name == "users_stop":
        c.stop_jobs("discovery")
        return {"ok": True}
    if name == "find":
        args = []
        if a.get("zone") not in (None, ""):
            args += ["--zone", str(int(a["zone"]))]
        if a.get("capability"):
            args += ["--capability", str(a["capability"])]
        r = subprocess.run(ctl + ["find", *args], capture_output=True, text=True, timeout=15, cwd=ROOT)
        answers, verdict = [], ""
        for line in r.stdout.splitlines():
            try:
                answers.append(json.loads(line))
            except json.JSONDecodeError:
                verdict = line
        ev = {"type": "find", "query": {"zone": a.get("zone"), "capability": a.get("capability")},
              "answers": answers, "verdict": verdict or r.stderr.strip()}
        BUS.publish(ev)
        return ev
    if name == "directory":
        r = subprocess.run(ctl + ["directory"], capture_output=True, text=True, timeout=20, cwd=ROOT)
        nodes, verdict = [], ""
        for line in r.stdout.splitlines():
            try:
                nodes.append(json.loads(line))
            except json.JSONDecodeError:
                verdict = line
        ev = {"type": "directory", "nodes": nodes, "verdict": verdict or r.stderr.strip()}
        BUS.publish(ev)
        return ev

    # ---- scenario 7: direct P2P exchange
    if name == "p2p":
        if c.busy("p2p"):
            raise ValueError("the P2P exchange is already running")
        c.run("p2p", "Direct P2P exchange", [str(LOADGEN), "p2p-demo", "--config", cfg, "--machine",
                                             str(c.ui_machine), "--zone", str(int(a.get("zone", 5)))],
              env={"RM_UI_EVENTS": "1"})
        return {"ok": True}

    # ---- scenario 8: offline peer
    if name == "offline":
        if c.busy("offline"):
            raise ValueError("an offline episode is already running")
        secs = float(a.get("secs", 15))
        cfgp = c.derived_config("offline")
        run_id = tomllib.loads(Path(cfgp).read_text())["run"]["run_id"]
        cmd = [str(LOADGEN), "run", "--config", cfgp, "--machine", str(c.ui_machine), "--mode", "open",
               "--seed", "7", "--rate", "12", "--processes", "1", "--users", "20", "--warmup-secs", "0",
               "--duration-secs", str(int(secs + 18)), "--drain-secs", "3", "--offline-secs", f"{secs:g}",
               "--offline-first-secs", "5", "--offline-every-secs", "0"]
        log("offline", f"one more client process joins (20 users writing) and, 5 s later, loses its link for "
                       f"{secs:g} s while everyone else keeps writing", "say")
        stop = threading.Event()
        threading.Thread(target=tail_offline, args=(UI_RUNS / "logs" / run_id, stop), daemon=True).start()
        c.run("offline", "Offline peer", cmd, on_done=lambda _: (time.sleep(1.5), stop.set()))
        return {"ok": True}

    # ---- scenario 9: conflicting claim
    if name == "conflict":
        if c.busy("conflict"):
            raise ValueError("the conflicting claim is already running")
        c.run("conflict", "Conflicting claim", [str(LOADGEN), "conflict", "--config", cfg, "--machine",
                                                str(c.ui_machine), "--zone", str(int(a.get("zone", 4))),
                                                "--offline-secs", f"{float(a.get('secs', 5)):g}"],
              env={"RM_UI_EVENTS": "1"})
        return {"ok": True}

    if name == "stop_tab":
        c.stop_jobs(str(a.get("tab")))
        return {"ok": True}
    raise ValueError(f"unknown action {name!r}")


def tail_offline(folder: Path, stop: threading.Event):
    """Turns the offline process's event log into UI events (demo step 8)."""
    seen: dict[Path, int] = {}
    while not stop.is_set():
        for f in sorted(folder.glob("*.jsonl")) if folder.exists() else []:
            if "frontend" in f.name:
                continue
            try:
                lines = f.read_text().splitlines()
            except OSError:
                continue
            for line in lines[seen.get(f, 0):]:
                try:
                    e = json.loads(line)
                except json.JSONDecodeError:
                    continue
                k = e.get("kind")
                if k in ("offline_start", "offline_queued", "offline_read", "offline_end", "conflict",
                         "reconciled"):
                    e = {key: v for key, v in e.items() if key not in ("ts_ns", "mono_ns", "run_id", "machine")}
                    BUS.publish({"type": "ui", "tab": "offline", "event": dict(e, ev=k)})
            seen[f] = len(lines)
        time.sleep(0.3)


def poller(c: Cluster, every: float):
    """Polls the nodes. While a node is silenced, catching up or unreachable,
    every 0.1 s instead, so a rejoin's SYNCING state (a few hundred ms) is
    seen, as `demo_helper.py recovery` does."""
    while True:
        t = time.time()
        nodes = c.status()
        with c.lock:
            jobs = [{"id": j["id"], "tab": j["tab"], "title": j["title"]} for j in c.jobs.values()]
        BUS.publish({"type": "status", "nodes": nodes, "config": c.config(), "jobs": jobs,
                     "managed": c.managed})
        unsettled = any(n.get("error") or n.get("silenced") or str(n.get("status", "Active")) != "Active"
                        for n in nodes)
        time.sleep(max(0.02, (0.1 if unsettled else every) - (time.time() - t)))


# ------------------------------------------------------------------ HTTP


def make_handler(c: Cluster):
    class H(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):  # quiet
            pass

        def send(self, code, body: bytes, ctype="application/json"):
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            path = self.path.split("?", 1)[0]
            if path == "/api/events":
                return self.events()
            if path == "/api/info":
                info = {"managed": c.managed, "config": c.config(), "ui_machine": c.ui_machine,
                        "local": bool(c.args.local)}
                return self.send(200, json.dumps(info).encode())
            if path.startswith("/files/"):
                return self.file(path[len("/files/"):])
            if path == "/":
                path = "/index.html"
            f = (STATIC / path.lstrip("/")).resolve()
            if not str(f).startswith(str(STATIC)) or not f.is_file():
                return self.send(404, b"not found", "text/plain")
            ctype = mimetypes.guess_type(f.name)[0] or "application/octet-stream"
            return self.send(200, f.read_bytes(), ctype)

        def file(self, rel: str):
            f = (ROOT / rel).resolve()
            if not any(str(f).startswith(str(d.resolve())) for d in SERVED) or not f.is_file():
                return self.send(404, b"not found", "text/plain")
            return self.send(200, f.read_bytes(), mimetypes.guess_type(f.name)[0] or "application/octet-stream")

        def do_POST(self):
            if self.path != "/api/action":
                return self.send(404, b"{}")
            n = int(self.headers.get("Content-Length", 0))
            try:
                a = json.loads(self.rfile.read(n) or b"{}")
                res = act(c, a)
                return self.send(200, json.dumps(res).encode())
            except (ValueError, subprocess.TimeoutExpired, OSError) as e:
                return self.send(400, json.dumps({"error": str(e)}).encode())

        def events(self):
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Connection", "keep-alive")
            self.end_headers()
            q = BUS.subscribe()
            try:
                while True:
                    try:
                        ev = q.get(timeout=15)
                        self.wfile.write(f"data: {json.dumps(ev)}\n\n".encode())
                    except queue.Empty:
                        self.wfile.write(b": keep-alive\n\n")
                    self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError):
                pass
            finally:
                BUS.unsubscribe(q)

    return H


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="RescueMesh demo UI")
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--local", action="store_true", help="three nodes on this machine, started by the UI")
    mode.add_argument("--machines", type=Path, help="machines file: the cluster is started over ssh by the UI")
    mode.add_argument("--attach", action="store_true", help="use a cluster started elsewhere (needs --config)")
    ap.add_argument("--config", help="cluster config of an attached cluster")
    ap.add_argument("--base-config", help="base config for a cluster the UI starts")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8088)
    ap.add_argument("--ui-machine", type=int, default=9,
                    help="client machine number of the UI's own load and demo clients (default 9)")
    ap.add_argument("--poll", type=float, default=0.5, help="seconds between status polls")
    args = ap.parse_args(argv)
    if not (args.local or args.machines or args.attach):
        args.local = True
    if args.attach and not args.config:
        ap.error("--attach needs --config")
    os.chdir(ROOT)
    for b in (CTL, LOADGEN):
        if not b.exists():
            print(f"{b.relative_to(ROOT)} is missing: run cargo build --release", file=sys.stderr)
            return 2
    c = Cluster(args)
    threading.Thread(target=poller, args=(c, args.poll), daemon=True).start()
    srv = ThreadingHTTPServer((args.host, args.port), make_handler(c))
    srv.daemon_threads = True
    print(f"RescueMesh demo UI on http://{args.host}:{args.port}  "
          f"({'managed: ' + ('local' if args.local else str(args.machines)) if c.managed else 'attached: ' + args.config})")
    def on_term(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, on_term)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        c.stop_jobs()
    return 0


if __name__ == "__main__":
    sys.exit(main())
