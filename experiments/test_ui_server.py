"""Tests of the demo UI server (experiments/ui/server.py) that need no cluster."""

import argparse
import json
import sys
import threading
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent / "ui"))
import server  # noqa: E402


def cluster(**kw):
    args = argparse.Namespace(local=False, machines=None, attach=True, config="config/local.toml",
                              base_config=None, ui_machine=9)
    for k, v in kw.items():
        setattr(args, k, v)
    return server.Cluster(args)


def drain(q):
    out = []
    while not q.empty():
        out.append(q.get_nowait())
    return out


def test_attached_mode_refuses_to_start_or_load_the_cluster():
    c = cluster()
    for action in ("start", "start_auto", "base_load"):
        with pytest.raises(ValueError):
            server.act(c, {"action": action})


def test_an_unknown_action_is_an_error():
    with pytest.raises(ValueError, match="unknown action"):
        server.act(cluster(), {"action": "launch_missiles"})


def test_the_offline_clients_log_becomes_ui_events(tmp_path):
    q = server.BUS.subscribe()
    drain(q)
    stop = threading.Event()
    t = threading.Thread(target=server.tail_offline, args=(tmp_path, stop), daemon=True)
    t.start()
    lines = [
        {"kind": "offline_start", "process": "client9.0", "ts_ns": 1},
        {"kind": "client_send", "process": "client9.0"},  # not an offline event: ignored
        {"kind": "offline_queued", "process": "client9.0"},
        {"kind": "reconciled", "process": "client9.0", "delay_ms": 400, "replayed": 1},
    ]
    (tmp_path / "client9-0.jsonl").write_text("".join(json.dumps(x) + "\n" for x in lines))
    (tmp_path / "client9-frontend.jsonl").write_text(json.dumps({"kind": "offline_start"}) + "\n")
    deadline = time.time() + 3
    got = []
    while time.time() < deadline and len(got) < 3:
        got += [e for e in drain(q) if e.get("type") == "ui"]
        time.sleep(0.1)
    stop.set()
    server.BUS.unsubscribe(q)
    assert [e["event"]["ev"] for e in got] == ["offline_start", "offline_queued", "reconciled"]
    assert all(e["tab"] == "offline" for e in got)
    assert "ts_ns" not in got[0]["event"]
    assert got[2]["event"]["delay_ms"] == 400


def test_a_derived_config_has_its_own_run_id_and_log_folder(tmp_path, monkeypatch):
    monkeypatch.setattr(server, "UI_RUNS", tmp_path)
    c = cluster(config=str(Path(server.ROOT) / "config/local.toml"))
    path = c.derived_config("burst")
    import tomllib
    cfg = tomllib.loads(Path(path).read_text())
    assert cfg["run"]["run_id"].startswith("ui-burst-")
    assert cfg["run"]["log_dir"] == str(tmp_path / "logs")
    assert cfg["inject"]["enabled"] is False
