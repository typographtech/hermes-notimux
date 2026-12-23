"""Minimal JSON state for the notimux bridge.

The whole durable state is one small JSON document:

    {"streams": {"strm_...": {"cursor": "...", "recent_event_ids": [],
                              "last_error": null}}}

Rules honored here:

- commits are read-modify-write and serialized under one lock;
- every write is atomic (temp file + fsync + rename) so a crash at any
  moment leaves either the old or the new document, never a torn one;
- receipt history is capped, so ordinary replay deduplication is bounded;
- payloads and credentials are never stored: the API accepts only ids,
  cursors, and short error strings;
- malformed state is reported, never silently destroyed;
- a ``None`` path keeps everything in memory (smoke harness only).
"""

from __future__ import annotations

import json
import os
import threading
from pathlib import Path
from typing import Any

RECENT_EVENT_CAP = 256


class StateError(RuntimeError):
    """Raised when state cannot be loaded or committed."""


class JsonState:
    """One profile's bridge state: cursors, receipts, and last errors."""

    def __init__(self, path: str | Path | None, *, event_cap: int = RECENT_EVENT_CAP):
        self.path = Path(path) if path is not None else None
        self.event_cap = max(1, int(event_cap))
        self._lock = threading.Lock()
        self._doc: dict[str, Any] = {"streams": {}}

    def load(self) -> None:
        """Read the persisted document once at startup.

        A missing file is an empty state. A malformed file raises
        :class:`StateError` and is left untouched on disk.
        """

        if self.path is None:
            return
        with self._lock:
            if not self.path.exists():
                self._doc = {"streams": {}}
                return
            try:
                raw = json.loads(self.path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as exc:
                raise StateError(
                    f"notimux state file {self.path} is unreadable: {exc}"
                ) from exc
            self._doc = self._validate(raw)

    def _validate(self, raw: Any) -> dict[str, Any]:
        if not isinstance(raw, dict):
            raise StateError("notimux state must be a JSON object")
        streams = raw.get("streams")
        if streams is None:
            streams = {}
        if not isinstance(streams, dict):
            raise StateError("notimux state 'streams' must be a JSON object")
        cleaned: dict[str, Any] = {}
        for stream_id, entry in streams.items():
            if not isinstance(stream_id, str) or not isinstance(entry, dict):
                raise StateError("notimux state stream entries must be objects")
            cursor = entry.get("cursor")
            if cursor is not None and not isinstance(cursor, str):
                raise StateError("notimux state cursor must be a string or null")
            receipts = entry.get("recent_event_ids", [])
            if not isinstance(receipts, list) or not all(
                isinstance(item, str) for item in receipts
            ):
                raise StateError("notimux state recent_event_ids must be strings")
            last_error = entry.get("last_error")
            if last_error is not None and not isinstance(last_error, str):
                raise StateError("notimux state last_error must be a string or null")
            cleaned[stream_id] = {
                "cursor": cursor,
                "recent_event_ids": receipts[-self.event_cap :],
                "last_error": last_error,
            }
        return {"streams": cleaned}

    def stream_state(self, stream_id: str) -> dict[str, Any]:
        """A copy of one stream's cursor, receipt ids, and last error."""

        with self._lock:
            entry = self._doc["streams"].get(stream_id)
            if entry is None:
                return {
                    "cursor": None,
                    "recent_event_ids": [],
                    "last_error": None,
                }
            return {
                "cursor": entry.get("cursor"),
                "recent_event_ids": list(entry.get("recent_event_ids", [])),
                "last_error": entry.get("last_error"),
            }

    def commit(
        self,
        stream_id: str,
        *,
        cursor: str | None = None,
        set_cursor: bool = False,
        receipt: str | None = None,
        error: str | None = None,
        clear_error: bool = False,
    ) -> None:
        """Atomically apply one small change and persist the document.

        ``set_cursor`` distinguishes "advance to this cursor" from leaving the
        cursor untouched (receipt-only or error-only commits). A receipt that
        already exists is refreshed, not duplicated; the list stays capped.
        """

        with self._lock:
            entry = self._doc["streams"].setdefault(
                stream_id,
                {"cursor": None, "recent_event_ids": [], "last_error": None},
            )
            if set_cursor and cursor is not None:
                entry["cursor"] = cursor
            if receipt is not None:
                ids = [i for i in entry.get("recent_event_ids", []) if i != receipt]
                ids.append(receipt)
                entry["recent_event_ids"] = ids[-self.event_cap :]
            if clear_error:
                entry["last_error"] = None
            elif error is not None:
                entry["last_error"] = error[:500]
            if self.path is not None:
                self._write_locked()

    def _write_locked(self) -> None:
        assert self.path is not None
        tmp_path = self.path.with_name(self.path.name + ".tmp")
        data = json.dumps(self._doc, ensure_ascii=False, sort_keys=True, indent=1)
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with open(tmp_path, "w", encoding="utf-8") as handle:
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, self.path)
            dir_fd = os.open(self.path.parent, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except OSError as exc:
            raise StateError(f"could not persist notimux state: {exc}") from exc
