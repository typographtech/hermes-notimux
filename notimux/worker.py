"""One notimux stream worker: read, admit, persist, advance.

The commit boundary is the heart of the bridge:

    no cursor advancement without accepted admission and a persisted receipt.

The worker reads one occurrence and its cursor, hands it to the admission
callback, and only after acceptance persists the receipt and cursor and
updates its in-memory position. A refusal leaves the cursor unchanged; the
same occurrence is retried with backoff, never dropped or merged.

Transport is an explicit state machine:

- ``auto`` starts with stream;
- a stream failure enters poll mode from the same cursor;
- while polling, stream recovery is probed after a fixed cooldown;
- stream and poll are never consumed concurrently;
- the worker returns to stream only after a valid ``active`` frame;
- a failed probe resumes polling from the unchanged cursor.

Heartbeats are liveness signals only; they never advance the saved cursor.
Truncation is delivered as an explicit connector control and never advances
past an unadmitted occurrence. A null cursor starts from the initial tail
established by an immediate first poll.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from typing import Any

from .client import (
    NotimuxClient,
    NotimuxClientError,
    NotimuxJsonRpcError,
    NotimuxStreamIdleError,
)
from .protocol import (
    EVENT_GENERIC,
    TERMINAL_JSONRPC_CODES,
    EventOccurrence,
    StreamFrame,
    control_envelope,
    control_event_id,
    occurrence_envelope,
)
from .state import JsonState, StateError

logger = logging.getLogger(__name__)

AdmitFn = Callable[..., Awaitable[bool]]

BACKOFF_MIN_S = 1.0
BACKOFF_MAX_S = 30.0
RECOVERY_COOLDOWN_S = 60.0

# Mirrors gateway.wake.PERMANENT_REFUSAL_REASONS upstream: a refusal with one
# of these reasons is final for the message, not something backoff can fix.
PERMANENT_REFUSAL_REASONS = frozenset({"not_found", "invalid_params"})

# Default per-event admission retry budget before the worker stops loudly.
DEFAULT_MAX_RETRIES = 50


class StreamWorker:
    """Drives one stream from one cursor into one admission callback."""

    def __init__(
        self,
        *,
        client: NotimuxClient,
        state: JsonState,
        stream_id: str,
        admit: AdmitFn,
        admission_lock: asyncio.Lock | None = None,
        event_name: str = EVENT_GENERIC,
        transport: str = "auto",
        heartbeat_ms: int = 30000,
        recovery_cooldown_s: float = RECOVERY_COOLDOWN_S,
        max_retries: int = DEFAULT_MAX_RETRIES,
    ):
        self.client = client
        self.state = state
        self.stream_id = stream_id
        self.event_name = event_name
        self.admit = admit
        self.transport = transport if transport in {"auto", "stream", "poll"} else "auto"
        self.heartbeat_ms = max(1000, int(heartbeat_ms))
        self.recovery_cooldown_s = max(1.0, float(recovery_cooldown_s))
        self.max_retries = max(1, int(max_retries))
        self._admission_lock = admission_lock or asyncio.Lock()

        self.cursor: str | None = None
        self.receipts: list[str] = []
        self._failures = 0
        self._last_error: str | None = None
        self._terminal = False
        self._mode = "init"
        self._admitted = 0
        self._last_frame_at: float | None = None
        self._stopped = asyncio.Event()
        # Per-event admission refusal counts, keyed by message id (an
        # occurrence's eventId or a control notice's id). A key exists only
        # while its event is currently being retried; acceptance removes it.
        self._refusal_counts: dict[str, int] = {}

    # -- lifecycle ---------------------------------------------------------

    def stop(self) -> None:
        self._stopped.set()

    @property
    def terminal(self) -> bool:
        return self._terminal

    def status(self) -> dict[str, Any]:
        return {
            "stream": self.stream_id,
            "running": not self._stopped.is_set() and not self._terminal,
            "mode": self._mode,
            "cursor": self.cursor,
            "admitted_events": self._admitted,
            "consecutive_failures": self._failures,
            "admission_retries": dict(self._refusal_counts),
            "last_error": self._last_error,
            "terminal": self._terminal,
            "last_frame_at": self._last_frame_at,
        }

    def load_position(self) -> None:
        """Adopt the persisted cursor and receipts for this stream."""

        snapshot = self.state.stream_state(self.stream_id)
        self.cursor = snapshot["cursor"]
        self.receipts = list(snapshot["recent_event_ids"])
        self._last_error = snapshot["last_error"]

    # -- main loop ---------------------------------------------------------

    async def run(self) -> None:
        self.load_position()
        self._mode = "starting"
        try:
            handshake = await self._initial_handshake()
            if handshake == "stopped":
                return
            if self.transport == "poll":
                await self._poll_forever()
            elif self.transport == "stream":
                await self._stream_forever()
            else:
                await self._auto_forever()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # pragma: no cover - defensive loop guard
            logger.exception("notimux: stream %s worker crashed", self.stream_id)
            self._record_error(f"worker crashed: {exc}", terminal=True)
        finally:
            self._mode = "stopped" if not self._terminal else "terminal"
            logger.info("notimux: stream %s worker stopped", self.stream_id)

    async def _initial_handshake(self) -> str:
        """Establish the starting cursor immediately.

        A null cursor starts from now: one maxEvents=1 poll with no cursor
        returns the current tail, which is safe to persist at once. This also
        validates the token and the stream before any long-lived transport
        is opened, so revocation and deletion surface here as terminal.
        """

        if self.cursor is not None:
            return "ok"
        try:
            result = await self.client.poll(
                event_name=self.event_name, stream_id=self.stream_id, cursor=None
            )
        except NotimuxJsonRpcError as exc:
            self._handle_jsonrpc_error(exc)
            return "stopped" if self._terminal else "retry"
        except NotimuxClientError as exc:
            self._record_failure(str(exc))
            return "retry"
        if result.events:
            # Lost a race with a delivery at the exact starting position:
            # normal admission-gated processing still applies.
            if not await self._consume_poll_result(result):
                return "retry"
            return "ok"
        self._advance(result.cursor)
        return "ok"

    # -- transports --------------------------------------------------------

    async def _auto_forever(self) -> None:
        mode = "stream"
        stream_retry_at = 0.0
        while not self._stopped.is_set() and not self._terminal:
            if mode == "stream":
                outcome = await self._stream_once()
                if outcome == "stopped":
                    return
                if outcome == "ok":
                    # Graceful server-initiated close: reconnect promptly.
                    await self._interruptible_sleep(BACKOFF_MIN_S)
                    continue
                mode = "poll"
                stream_retry_at = time.monotonic() + self.recovery_cooldown_s
                await self._backoff_sleep()
                continue

            # poll mode, with periodic stream recovery probes.
            outcome, next_poll_ms = await self._poll_step()
            if outcome == "stopped":
                return
            if outcome == "ok":
                await self._interruptible_sleep(next_poll_ms)
            else:
                await self._backoff_sleep()
            if time.monotonic() >= stream_retry_at:
                probe_ok, probe_outcome = await self._probe_stream()
                if probe_outcome == "stopped":
                    return
                if probe_ok:
                    mode = "stream"
                else:
                    stream_retry_at = (
                        time.monotonic() + self.recovery_cooldown_s
                    )

    async def _stream_forever(self) -> None:
        while not self._stopped.is_set() and not self._terminal:
            outcome = await self._stream_once()
            if outcome == "stopped":
                return
            await self._backoff_sleep()

    async def _poll_forever(self) -> None:
        while not self._stopped.is_set() and not self._terminal:
            outcome, next_poll_ms = await self._poll_step()
            if outcome == "stopped":
                return
            if outcome == "ok":
                await self._interruptible_sleep(next_poll_ms)
            else:
                await self._backoff_sleep()

    async def _probe_stream(self) -> tuple[bool, str]:
        """Try stream again; return (mode_switched, outcome)."""

        outcome = await self._stream_once()
        if outcome == "stopped":
            return False, "stopped"
        # A valid active frame was seen if the stream got past connection
        # setup; _stream_once records that in _stream_was_valid.
        if self._stream_was_valid:
            return True, outcome
        return False, outcome

    # -- poll --------------------------------------------------------------

    async def _poll_step(self) -> tuple[str, float]:
        """One poll attempt. Returns (outcome, next_poll_ms)."""

        self._mode = "poll"
        try:
            result = await self.client.poll(
                event_name=self.event_name, stream_id=self.stream_id, cursor=self.cursor
            )
        except NotimuxJsonRpcError as exc:
            self._handle_jsonrpc_error(exc)
            return "stopped", 0.0
        except NotimuxClientError as exc:
            self._record_failure(str(exc))
            return "retry", 0.0
        ok = await self._consume_poll_result(result)
        if ok:
            self._failures = 0
            return "ok", max(0.25, min(result.next_poll_ms / 1000.0, BACKOFF_MAX_S))
        return "retry", 0.0

    async def _consume_poll_result(self, result: Any) -> bool:
        """Admission-gate one maxEvents=1 poll response and its cursor.

        The response cursor commits only after every occurrence (and any
        truncation control) in the response is admitted. A refusal leaves
        the cursor unchanged, so the next poll replays the same occurrence.
        """

        if result.truncated:
            control_id = control_event_id("truncated", result.cursor)
            if control_id not in self.receipts:
                if not await self._deliver_control(
                    "truncated", cursor=result.cursor, set_cursor=False
                ):
                    return False
        for occurrence in result.events:
            if not await self._consume_occurrence(occurrence, result.cursor):
                return False
        return self._advance(result.cursor)

    async def _consume_occurrence(
        self, occurrence: EventOccurrence, cursor: str | None
    ) -> bool:
        if occurrence.event_id in self.receipts:
            # Ordinary replay of an already-admitted occurrence: safe to
            # advance past it without re-admitting.
            return True
        if not await self._deliver_occurrence(occurrence):
            return False
        if cursor is not None:
            return self._advance(cursor)
        return True

    # -- stream ------------------------------------------------------------

    _stream_was_valid = False

    async def _stream_once(self) -> str:
        """Run one events/stream connection to its end.

        Returns "ok" for a graceful close, "retry" for a transport or
        admission failure (cursor unchanged), and "stopped" when the stream
        or the token was revoked.
        """

        self._mode = "stream"
        self._stream_was_valid = False
        try:
            frames = self.client.stream(
                event_name=self.event_name,
                stream_id=self.stream_id,
                cursor=self.cursor,
                heartbeat_ms=self.heartbeat_ms,
            )
            async for frame in frames:
                if self._stopped.is_set():
                    # A stop request must land promptly even while
                    # heartbeats keep the connection alive.
                    return "stopped"
                self._last_frame_at = time.monotonic()
                outcome = await self._handle_stream_frame(frame)
                if outcome is not None:
                    return outcome
        except NotimuxJsonRpcError as exc:
            self._handle_jsonrpc_error(exc)
            return "stopped"
        except (NotimuxClientError, NotimuxStreamIdleError) as exc:
            self._record_failure(str(exc))
            return "retry"
        return "ok"

    async def _handle_stream_frame(self, frame: StreamFrame) -> str | None:
        """Handle one decoded frame; return an outcome or None to continue."""

        if frame.kind == "active":
            self._stream_was_valid = True
            if frame.truncated:
                control_id = control_event_id("truncated", frame.cursor or "")
                if control_id not in self.receipts:
                    if not await self._deliver_control(
                        "truncated", cursor=frame.cursor, set_cursor=True
                    ):
                        return "retry"
            return None

        if frame.kind == "heartbeat":
            # Liveness only: heartbeats never advance the saved cursor.
            return None

        if frame.kind == "event":
            assert frame.event is not None
            if not await self._consume_occurrence(frame.event, frame.event_cursor):
                # Refused: stop consuming so the occurrence can be retried
                # from the unchanged cursor. Nothing is dropped or merged.
                return "retry"
            return None

        if frame.kind == "terminated":
            detail = ""
            if frame.error is not None:
                detail = f"{frame.error.get('code')}: {frame.error.get('message')}"
            await self._deliver_control("terminated", cursor=frame.cursor,
                                        set_cursor=False, detail=detail)
            self._record_error(f"stream terminated: {detail}", terminal=True)
            return "stopped"

        if frame.kind == "final":
            return "ok"

        return None  # pragma: no cover - unknown frames are rejected upstream

    # -- delivery and commits ---------------------------------------------

    async def _deliver_occurrence(self, occurrence: EventOccurrence) -> bool:
        """Admission-gate one occurrence and persist its receipt.

        The admission lock covers only the admission call and the small
        receipt commit; it is never held across agent execution.
        """

        text = occurrence_envelope(
            event_name=self.event_name,
            stream_id=self.stream_id,
            occurrence=occurrence,
        )
        raw = {
            "kind": "notimux.event",
            "stream": self.stream_id,
            "event_name": self.event_name,
            "occurrence": occurrence.to_mapping(),
        }
        async with self._admission_lock:
            try:
                accepted = await self.admit(
                    text=text, message_id=occurrence.event_id, raw=raw
                )
            except Exception as exc:
                # Admission refusals raise (AuthorityRefusal, WakeNotAccepted,
                # drain guards). They are never worker crashes.
                self._admission_exception(occurrence.event_id, exc)
                return False
            if not accepted:
                self._admission_refused(occurrence.event_id, None)
                return False
            try:
                self.state.commit(self.stream_id, receipt=occurrence.event_id)
            except StateError as exc:
                # The receipt is not durably ours: treat the occurrence as
                # not admitted. The cursor stays unchanged and the occurrence
                # is retried, at worst delivering a duplicate.
                self._record_error(f"receipt persist failed: {exc}", terminal=False)
                return False
        self._admitted += 1
        self._refusal_counts.pop(occurrence.event_id, None)
        self._note_receipt(occurrence.event_id)
        return True

    async def _deliver_control(
        self,
        control_type: str,
        *,
        cursor: str | None,
        set_cursor: bool,
        detail: str | None = None,
    ) -> bool:
        """Deliver one connector-originated transport control notice."""

        control_id = control_event_id(control_type, cursor or "")
        text = control_envelope(control_type=control_type, cursor=cursor, detail=detail)
        raw = {"kind": "notimux.control", "type": control_type}
        if cursor is not None:
            raw["cursor"] = cursor
        if detail is not None:
            raw["detail"] = detail
        async with self._admission_lock:
            try:
                accepted = await self.admit(text=text, message_id=control_id, raw=raw)
            except Exception as exc:
                self._admission_exception(control_id, exc)
                return False
            if not accepted:
                self._admission_refused(control_id, None)
                return False
            try:
                self.state.commit(
                    self.stream_id,
                    receipt=control_id,
                    set_cursor=set_cursor,
                    cursor=cursor,
                )
            except StateError as exc:
                self._record_error(f"control persist failed: {exc}", terminal=False)
                return False
        self._refusal_counts.pop(control_id, None)
        self._note_receipt(control_id)
        if set_cursor and cursor is not None:
            self.cursor = cursor
        return True

    def _advance(self, cursor: str | None) -> bool:
        """Persist a cursor that is safe by construction.

        Called for empty poll responses, admitted occurrences' cursors, and
        replayed occurrences that were already admitted in a past life. A
        failed persist leaves the in-memory position unchanged so the
        cursor is retried.
        """

        if cursor is None or cursor == self.cursor:
            return True
        try:
            self.state.commit(self.stream_id, set_cursor=True, cursor=cursor,
                              clear_error=True)
        except StateError as exc:
            self._record_error(f"cursor persist failed: {exc}", terminal=False)
            return False
        self.cursor = cursor
        self._failures = 0
        self._last_error = None
        return True

    def _note_receipt(self, event_id: str) -> None:
        self.receipts = [i for i in self.receipts if i != event_id]
        self.receipts.append(event_id)
        self.receipts = self.receipts[-self.state.event_cap :]

    # -- failure bookkeeping ----------------------------------------------

    def _admission_exception(self, message_id: str, exc: Exception) -> None:
        """Classify one raised admission refusal.

        Permanent refusal reasons (mirroring gateway.wake upstream) stop the
        worker at once: backoff cannot fix them. Anything else is counted
        toward the per-event retry budget.
        """

        reason = str(getattr(exc, "reason", None) or type(exc).__name__)
        if bool(getattr(exc, "permanent", False)) or reason in PERMANENT_REFUSAL_REASONS:
            self._record_error(
                f"admission refused permanently ({reason}) for {message_id}; "
                "occurrence remains unacknowledged",
                terminal=True,
            )
            return
        self._admission_refused(message_id, reason)

    def _admission_refused(self, message_id: str, reason: str | None) -> None:
        """Count one admission refusal for one message id.

        When the per-event budget is exhausted the worker stops loudly: the
        occurrence is NOT dropped and the cursor does NOT advance — it stays
        unacknowledged in notimux's durable log and the operator decides.
        """

        count = self._refusal_counts.get(message_id, 0) + 1
        self._refusal_counts[message_id] = count
        if count >= self.max_retries:
            logger.error(
                "notimux: stream %s admission limit reached for %s after %d "
                "attempts (%s); occurrence remains unacknowledged",
                self.stream_id,
                message_id,
                count,
                reason or "refused",
            )
            self._record_error(
                f"admission limit reached for {message_id} after {count} "
                f"attempts; occurrence remains unacknowledged",
                terminal=True,
            )
            return
        logger.info(
            "notimux: stream %s admission refused for %s (attempt %d/%d%s)",
            self.stream_id,
            message_id,
            count,
            self.max_retries,
            f": {reason}" if reason else "",
        )

    def _record_failure(self, message: str) -> None:
        self._failures += 1
        self._record_error(message, terminal=False)

    def _record_error(self, message: str, *, terminal: bool) -> None:
        self._last_error = message[:500]
        if terminal:
            self._terminal = True
            logger.error(
                "notimux: stream %s is terminal: %s", self.stream_id, message
            )
        else:
            logger.warning(
                "notimux: stream %s failure #%d: %s",
                self.stream_id,
                self._failures,
                message,
            )
        try:
            self.state.commit(self.stream_id, error=message)
        except Exception:  # pragma: no cover - state failure already logged
            logger.exception("notimux: could not record error in state")

    def _handle_jsonrpc_error(self, exc: NotimuxJsonRpcError) -> None:
        if exc.code in TERMINAL_JSONRPC_CODES:
            self._record_error(f"notimux rejected the stream: {exc}", terminal=True)
        else:
            self._record_failure(f"notimux JSON-RPC error ({exc.code})")

    async def _backoff_sleep(self) -> None:
        delay = min(BACKOFF_MAX_S, BACKOFF_MIN_S * (2 ** max(0, self._failures - 1)))
        await self._interruptible_sleep(delay)

    async def _interruptible_sleep(self, seconds: float) -> None:
        try:
            await asyncio.wait_for(self._stopped.wait(), timeout=max(0.0, seconds))
        except TimeoutError:
            pass
