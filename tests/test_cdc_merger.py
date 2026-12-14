import json

from data_cdc_merger import apply_events, compact_events
from data_cdc_merger.cli import main

EVENTS = [
    {"op": "insert", "key": "u1", "row": {"name": "Ada", "plan": "free"}, "ts": 1},
    {"op": "update", "key": "u1", "changes": {"plan": "pro"}, "ts": 2},
    {"op": "insert", "key": "u2", "row": {"name": "Bo"}, "ts": 3},
    {"op": "delete", "key": "u2", "ts": 4},
    {"op": "update", "key": "u1", "changes": {"plan": "team"}, "ts": 5},
]


def test_apply_and_compact():
    result = apply_events(EVENTS)
    assert result["state"]["u1"] == {"name": "Ada", "plan": "team"}
    assert "u2" not in result["state"]
    assert result["tombstones"] == ["u2"]
    assert result["stats"]["deletes"] == 1
    compact = compact_events(EVENTS)
    assert {e["key"] for e in compact} == {"u1", "u2"}
    assert len(compact) == 2


def test_out_of_order_events():
    shuffled = [EVENTS[2], EVENTS[0], EVENTS[4], EVENTS[1], EVENTS[3]]
    assert apply_events(shuffled)["state"] == apply_events(EVENTS)["state"]


def test_cli(tmp_path, capsys):
    events = tmp_path / "cdc.jsonl"
    events.write_text("\n".join(json.dumps(e) for e in EVENTS))
    assert main([str(events), "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["state"]["u1"]["plan"] == "team"
