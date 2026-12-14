# data-cdc-merger

Applies insert/update/delete change-data-capture streams into compacted state tables with tombstones and per-operation stats. Written in Python for data pipelines, data quality, and analytics, it runs locally and its test suite is fully testable offline.

## Problem

CDC streams replay history on every rebuild. This merger orders events by timestamp/sequence, compacts to the latest event per key, and materializes current state with delete tombstones.

## Quickstart

1. Install:

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
```

2. Apply a CDC JSONL stream to state:

```bash
data-cdc-merger cdc.jsonl --output state.jsonl
```

3. Or inspect the compacted stream / JSON report:

```bash
data-cdc-merger cdc.jsonl --compact-only
```

## Architecture

Events sort by `(ts, seq)` so out-of-order delivery still converges. Updates merge changes into existing rows (upserting when missing), deletes record tombstones, and compaction keeps only the final event per key.

## Usage

```python
from data_cdc_merger import apply_events

result = apply_events(events)
print(result["state"], result["stats"])
```

CLI flags: positional `events` (or `-` for stdin), `--base PATH`, `--output/-o`, `--compact-only`, and `--json`.

## License

Apache-2.0. See [LICENSE](LICENSE).
