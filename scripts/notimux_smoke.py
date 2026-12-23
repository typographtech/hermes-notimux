#!/usr/bin/env python3
"""Live smoke harness for the notimux bridge.

Drives the real client, protocol, state, and worker code against a real
notimux endpoint with a printing admission callback, so every live run
exercises the exact delivery path the Hermes adapter uses. The harness keeps
only an in-memory cursor (``JsonState(None)``): nothing is persisted.

Usage:

    NOTIMUX_URL=http://127.0.0.1:18080/mcp \\
    NOTIMUX_TOKEN=ntmx_... \\
    uv run python scripts/notimux_smoke.py \\
        --stream strm_example --transport auto --max-events 1

Canonical occurrence JSON goes to stdout; diagnostics go to stderr. Ctrl-C
exits cleanly and prints the in-memory cursor for replay with --cursor.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from notimux.client import NotimuxClient, NotimuxClientError  # noqa: E402
from notimux.protocol import EVENT_GENERIC, PROTOCOL_VERSION  # noqa: E402
from notimux.state import JsonState  # noqa: E402
from notimux.worker import StreamWorker  # noqa: E402


def log(message: str) -> None:
    print(message, file=sys.stderr, flush=True)


def make_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stream", help="stream id to watch (strm_...)")
    parser.add_argument(
        "--transport",
        choices=("auto", "stream", "poll"),
        default="auto",
        help="transport mode (default auto: stream with poll fallback)",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=1,
        help="exit after this many admitted occurrences (0 = run forever)",
    )
    parser.add_argument("--cursor", default=None, help="resume from this cursor")
    parser.add_argument(
        "--heartbeat-ms", type=int, default=30000, help="requested heartbeat"
    )
    parser.add_argument(
        "--event-name", default=EVENT_GENERIC, help="MCP event name to subscribe"
    )
    parser.add_argument(
        "--list-streams", action="store_true", help="list streams and exit"
    )
    return parser


class PrintingAdmission:
    """Prints each admitted envelope to stdout; can refuse on demand."""

    def __init__(self, *, max_events: int):
        self.max_events = max_events
        self.count = 0

    async def __call__(self, *, text: str, message_id: str, raw: dict) -> bool:
        del message_id
        print(text, flush=True)
        self.count += 1
        return True


async def amain(args: argparse.Namespace) -> int:
    logging.basicConfig(
        level=logging.INFO, format="%(levelname)s %(name)s: %(message)s"
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    url = os.environ.get("NOTIMUX_URL", "").strip()
    token = os.environ.get("NOTIMUX_TOKEN", "").strip()
    if not url or not token:
        log("NOTIMUX_URL and NOTIMUX_TOKEN are required")
        return 2

    client = NotimuxClient(url, token)
    try:
        await client.discover()
        log(f"discover ok: notimux speaks MCP revision {PROTOCOL_VERSION}")
        if args.list_streams:
            streams = await client.list_streams()
            for stream in streams:
                log(
                    f"stream {stream.stream_id} "
                    f"name={stream.name!r} source={stream.source!r}"
                )
            return 0
        if not args.stream:
            log("--stream is required unless --list-streams is given")
            return 2

        admit = PrintingAdmission(max_events=args.max_events)
        state = JsonState(None)
        worker = StreamWorker(
            client=client,
            state=state,
            stream_id=args.stream,
            admit=admit,
            event_name=args.event_name,
            transport=args.transport,
            heartbeat_ms=args.heartbeat_ms,
        )
        if args.cursor:
            state.commit(args.stream, set_cursor=True, cursor=args.cursor)
        log(
            f"watching {args.stream} via {args.transport} "
            f"starting at cursor {args.cursor or '<tail>'}"
        )
        task = asyncio.create_task(worker.run(), name="notimux-smoke")
        budget_reached = False
        last_mode: str | None = None
        try:
            while True:
                mode = worker.status()["mode"]
                if mode != last_mode:
                    log(f"transport mode: {mode}")
                    last_mode = mode
                if (
                    not budget_reached
                    and args.max_events
                    and admit.count >= args.max_events
                ):
                    log(f"admission budget reached ({admit.count} event(s))")
                    worker.stop()
                    budget_reached = True
                try:
                    await asyncio.wait_for(asyncio.shield(task), timeout=0.1)
                    break
                except TimeoutError:
                    continue
        except asyncio.CancelledError:
            worker.stop()
            with contextlib.suppress(asyncio.CancelledError, TimeoutError):
                await asyncio.wait_for(task, timeout=2.0)
            raise
        log(f"final status: {json.dumps(worker.status(), sort_keys=True)}")
        log(f"in-memory cursor for replay: {worker.cursor}")
        return 0
    except NotimuxClientError as exc:
        log(f"notimux error: {exc}")
        return 1
    finally:
        await client.aclose()


def main() -> int:
    args = make_parser().parse_args()
    try:
        return asyncio.run(amain(args))
    except KeyboardInterrupt:
        log("interrupted; nothing was persisted (in-memory cursor only)")
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
