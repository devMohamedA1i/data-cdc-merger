"""Change-data-capture stream application into compacted state."""

from __future__ import annotations

import copy


def apply_events(events, initial=None):
    """Apply CDC events in (timestamp, seq) order; return compacted state."""
    state = {str(k): copy.deepcopy(v) for k, v in (initial or {}).items()}
    deleted = set()

    def sort_key(event):
        return (event.get("ts", 0), event.get("seq", 0))

    stats = {"applied": 0, "inserts": 0, "updates": 0, "deletes": 0, "ignored": 0}
    for event in sorted(events or [], key=sort_key):
        op = str(event.get("op", "")).lower()
        key = event.get("key")
        if key is None or op not in {"insert", "update", "delete", "upsert"}:
            stats["ignored"] += 1
            continue
        key = str(key)
        if op == "delete":
            state.pop(key, None)
            deleted.add(key)
            stats["deletes"] += 1
        elif op == "update" and key in state:
            state[key].update(copy.deepcopy(event.get("changes") or event.get("row") or {}))
            stats["updates"] += 1
        elif op == "upsert":
            state[key] = copy.deepcopy(event.get("row") or {})
            deleted.discard(key)
            stats["updates" if key in state else "inserts"] += 1
        elif op == "insert":
            state[key] = copy.deepcopy(event.get("row") or {})
            deleted.discard(key)
            stats["inserts"] += 1
        else:  # update on missing key behaves as upsert of changes
            state[key] = copy.deepcopy(event.get("changes") or event.get("row") or {})
            deleted.discard(key)
            stats["updates"] += 1
        stats["applied"] += 1
    return {"state": state, "tombstones": sorted(deleted), "stats": stats}


def compact_events(events):
    """Keep only the last event per key (plus full history count)."""
    latest = {}
    for event in events or []:
        key = str(event.get("key"))
        current = latest.get(key)
        if current is None or (event.get("ts", 0), event.get("seq", 0)) >= (
            current.get("ts", 0),
            current.get("seq", 0),
        ):
            latest[key] = event
    return [latest[k] for k in sorted(latest)]


def render_state_jsonl(state):
    import json

    return "".join(
        json.dumps({"key": k, "row": state[k]}, sort_keys=True) + "\n" for k in sorted(state)
    )
