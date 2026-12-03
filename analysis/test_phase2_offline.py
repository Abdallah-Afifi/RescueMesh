import json
from pathlib import Path
from analysis.phase2_offline import summarize

def test_offline_metrics(tmp_path: Path):
    (tmp_path/"client1-0.jsonl").write_text("\n".join(json.dumps(x) for x in [
        {"kind":"offline_start"},
        {"kind":"pending_held","count":3},
        {"kind":"pending_dropped","count":2},
        {"kind":"reconciled","replayed":4,"committed_changes":5,"peer_updates":3,"obsolete_dropped":1,"conflicts":2,"reconciliation_delay_ms":1200},
    ]))
    m=summarize(tmp_path)
    assert m["offline_sessions"] == 1
    assert m["replayed"] == 4
    assert m["pending_held"] == 3
    assert m["obsolete_dropped"] == 3
    assert m["conflicts"] == 2
    assert m["mean_reconciliation_delay_ms"] == 1200
