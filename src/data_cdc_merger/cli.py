"""CLI for data-cdc-merger."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from . import __version__
from .core import apply_events, compact_events, render_state_jsonl


def build_parser():
    p = argparse.ArgumentParser(
        prog="data-cdc-merger", description="Apply CDC events into a compacted state table."
    )
    p.add_argument(
        "events", nargs="?", default="-", type=Path, help="JSONL CDC events file, or - for stdin"
    )
    p.add_argument("--base", type=Path, help="initial state JSON object file")
    p.add_argument("--output", "-o", type=Path, help="write state JSONL here")
    p.add_argument(
        "--compact-only", action="store_true", help="output only the compacted event stream"
    )
    p.add_argument("--json", action="store_true", help="wrap output in a JSON report")
    p.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    return p


def main(argv=None):
    args = build_parser().parse_args(argv)
    try:
        text = (
            sys.stdin.read() if str(args.events) == "-" else args.events.read_text(encoding="utf-8")
        )
        events = [json.loads(line) for line in text.splitlines() if line.strip()]
        initial = json.loads(args.base.read_text(encoding="utf-8")) if args.base else {}
        if args.compact_only:
            out = "".join(json.dumps(e, sort_keys=True) + "\n" for e in compact_events(events))
            if args.output:
                args.output.write_text(out, encoding="utf-8")
            else:
                sys.stdout.write(out)
            return 0
        result = apply_events(events, initial)
        if args.json and not args.output:
            print(json.dumps(result, indent=2))
            return 0
        out = render_state_jsonl(result["state"])
        if args.output:
            args.output.write_text(out, encoding="utf-8")
            print(f"wrote {len(result['state'])} rows stats={result['stats']}")
        else:
            sys.stdout.write(out)
            print(f"# stats={result['stats']} tombstones={result['tombstones']}", file=sys.stderr)
        return 0
    except Exception as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
