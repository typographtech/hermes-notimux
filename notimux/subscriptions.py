"""Supervision of routing-neutral notimux subscriptions.

Each active local subscription owns one worker. A worker consumes exactly one
notimux source and delivers to exactly one explicit target. It advances its
cursor only after Hermes confirms admission. notimux remains the durable event
outbox; this process stores only cursors, receipts, and status.
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from dataclasses import dataclass
from typing import Any

from . import protocol
from .client import NotimuxClient, NotimuxClientError, NotimuxJsonRpcError
from .protocol import EventOccurrence, StreamFrame
from .state import StateStore, SubscriptionRecord
from .targets import DeliveryResult, DeliveryTarget, deliver_to_target

logger = logging.getLogger(__name__)

_TERMINAL_JSONRPC_CODES = frozenset({protocol.NOT_FOUND, protocol.FORBIDDEN})
_FALLBACK_JSONRPC_CODES = frozenset(
    {protocol.UNSUPPORTED, protocol.RESOURCE_EXHAUSTED}
)
_MAX_FAILURES_BEFORE_ERROR_STATUS = 10
_BACKOFF_INITIAL_S = 1.0
_BACKOFF_MAX_S = 60.0


@dataclass
class WorkerStatus:
    subscription_id: str
    running: bool
    transport: str
    consecutive_failures: int
    last_activity_at: float | None

    def to_mapping(self) -> dict[str, Any]:
        return {
            "subscription_id": self.subscription_id,
            "running": self.running,
            "transport": self.transport,
            "consecutive_failures": self.consecutive_failures,
            "last_activity_at": self.last_activity_at,
        }


class SubscriptionWorker:
    """One source, one target, one cursor, one transport task."""

    def __init__(
        self,
        *,
        record: SubscriptionRecord,
        client: NotimuxClient,
        state: StateStore,
        adapter: Any,
        plugin_ctx: Any,
        target_lock: asyncio.Lock,
        heartbeat_ms: int,
    ):
        self.record = record
        self.client = client
        self.state = state
        self.adapter = adapter
        self.plugin_ctx = plugin_ctx
        self.target_lock = target_lock
        self.heartbeat_ms = heartbeat_ms
        self.target = DeliveryTarget(
            kind=record.target_kind, ref=record.target_ref
        )
        self.failures = 0
        self.last_activity_at: float | None = None
        self.stopped = asyncio.Event()
        self.task: asyncio.Task[None] | None = None

    @property
    def subscription_id(self) -> str:
        return self.record.subscription_id

    def _target_key(self) -> tuple[str, str]:
        return (self.target.kind, self.target.ref)

    def _note_activity(self) -> None:
        self.last_activity_at = time.monotonic()

    def _failure_delay(self) -> float:
        delay = min(_BACKOFF_MAX_S, _BACKOFF_INITIAL_S * (2 ** min(self.failures, 8)))
        return delay * (0.8 + random.random() * 0.4)

    async def _deliver_envelope(
        self, *, text: str, message_id: str, raw_message: dict[str, Any]
    ) -> DeliveryResult:
        async with self.target_lock:
            return await deliver_to_target(
                adapter=self.adapter,
                plugin_ctx=self.plugin_ctx,
                target=self.target,
                text=text,
                message_id=message_id,
                raw_message=raw_message,
            )

    async def _handle_control(self, control_type: str, cursor: str) -> bool:
        event_id = protocol.control_event_id(control_type, cursor)
        if self.state.receipt_seen(self.subscription_id, event_id):
            self.state.record_receipt(self.subscription_id, event_id)
            return True

        text = protocol.control_envelope(
            subscription_id=self.subscription_id,
            control_type=control_type,
            cursor=cursor,
        )
        result = await self._deliver_envelope(
            text=text,
            message_id=event_id,
            raw_message={
                "kind": "notimux.control",
                "type": control_type,
                "cursor": cursor,
            },
        )
        if result is DeliveryResult.ACCEPTED:
            # A control receipt alone never advances the cursor: the same poll
            # result or active frame may still contain an unadmitted occurrence.
            self.state.record_receipt(self.subscription_id, event_id)
            return True

        self.state.record_failure(
            self.subscription_id,
            f"target did not accept {control_type} control notice",
        )
        return False

    async def _handle_occurrence(
        self, occurrence: EventOccurrence, cursor: str
    ) -> bool:
        if self.state.receipt_seen(self.subscription_id, occurrence.event_id):
            # Ordinary at-least-once replay of an event already accepted by
            # this target. Advance past it without asking Hermes to run again.
            self.state.record_delivery(
                self.subscription_id, occurrence.event_id, cursor
            )
            return True

        text = protocol.occurrence_envelope(
            subscription_id=self.subscription_id,
            event_name=self.record.event_name,
            stream_id=self.record.stream_id,
            occurrence=occurrence,
        )
        result = await self._deliver_envelope(
            text=text,
            message_id=f"{self.subscription_id}:{occurrence.event_id}",
            raw_message=occurrence.to_mapping(),
        )
        if result is DeliveryResult.ACCEPTED:
            self.state.record_delivery(
                self.subscription_id, occurrence.event_id, cursor
            )
            self.failures = 0
            self._note_activity()
            return True

        self.failures += 1
        self.state.record_failure(
            self.subscription_id,
            "target did not accept occurrence",
            terminal=self.failures >= _MAX_FAILURES_BEFORE_ERROR_STATUS,
        )
        return False

    async def poll_once(self) -> str:
        """Run one one-event poll and advance only after accepted delivery."""

        record = self.state.get_subscription(self.subscription_id)
        if record is None or record.status == "stopped":
            return "stopped"
        self.record = record

        result = await self.client.poll(
            event_name=record.event_name,
            stream_id=record.stream_id,
            cursor=record.cursor,
            max_events=1,
        )
        self._note_activity()

        if result.truncated and not await self._handle_control(
            "truncated", result.cursor
        ):
            return "retry"

        if result.events:
            occurrence = result.events[0]
            if not await self._handle_occurrence(occurrence, result.cursor):
                return "retry"
        else:
            # An empty poll has no occurrence to admit, so its final position is
            # safe to persist. A truncated empty poll is handled above first.
            self.state.advance_cursor(self.subscription_id, result.cursor)

        if result.has_more:
            return "ok"

        try:
            await asyncio.wait_for(
                self.stopped.wait(), timeout=max(0.1, result.next_poll_ms / 1000)
            )
        except TimeoutError:
            pass
        return "ok"

    async def stream_once(self) -> str:
        """Run one events/stream request until it closes or needs fallback."""

        record = self.state.get_subscription(self.subscription_id)
        if record is None or record.status == "stopped":
            return "stopped"
        self.record = record

        async for frame in self.client.stream(
            event_name=record.event_name,
            stream_id=record.stream_id,
            cursor=record.cursor,
            heartbeat_ms=self.heartbeat_ms,
        ):
            self._note_activity()
            outcome = await self._handle_stream_frame(frame)
            if outcome in {"active", "event", "heartbeat"}:
                continue
            return outcome

        return "closed"

    async def _handle_stream_frame(self, frame: StreamFrame) -> str:
        if frame.kind == "active":
            if frame.cursor is None:
                return "closed"
            if frame.truncated:
                if not await self._handle_control("truncated", frame.cursor):
                    return "retry"
            # The active cursor names the position before delivery begins,
            # whether or not a truncation control notice preceded it. Persisting
            # it makes a crash between active and first event resume exactly,
            # without pretending any event was delivered.
            self.state.advance_cursor(self.subscription_id, frame.cursor)
            return "active"

        if frame.kind == "event":
            if frame.event is None or frame.event_cursor is None:
                return "retry"
            if not await self._handle_occurrence(frame.event, frame.event_cursor):
                return "retry"
            return "event"

        if frame.kind == "heartbeat":
            return "heartbeat"

        if frame.kind == "terminated":
            error = frame.error or {}
            code = int(error.get("code", 0))
            self.state.record_failure(
                self.subscription_id,
                f"notimux terminated subscription ({code})",
                terminal=True,
            )
            return "terminated"

        return "closed"

    async def run(self) -> None:
        logger.info(
            "notimux: subscription %s started (transport=%s target=%s)",
            self.subscription_id,
            self.record.transport,
            self.target.kind,
        )
        try:
            while not self.stopped.is_set():
                transport = self.record.transport
                if transport == "poll":
                    outcome = await self._run_poll_iteration()
                    if outcome == "stopped":
                        return
                    if outcome == "retry":
                        await self._sleep_backoff()
                    continue

                try:
                    outcome = await self.stream_once()
                    if outcome == "stopped":
                        return
                    if outcome == "terminated":
                        return
                    if outcome == "retry":
                        await self._sleep_backoff()
                        continue
                    # A graceful close or quiet final frame reconnects from the
                    # last accepted cursor after a short pause.
                    await self._sleep_quiet()
                    continue
                except NotimuxJsonRpcError as exc:
                    if exc.code in _TERMINAL_JSONRPC_CODES:
                        self.state.record_failure(
                            self.subscription_id,
                            f"notimux rejected subscription ({exc.code})",
                            terminal=True,
                        )
                        return
                    self.failures += 1
                    self.state.record_failure(
                        self.subscription_id,
                        f"stream JSON-RPC error ({exc.code})",
                        terminal=self.failures >= _MAX_FAILURES_BEFORE_ERROR_STATUS,
                    )
                    if (
                        exc.code in _FALLBACK_JSONRPC_CODES
                        and self.record.transport == "auto"
                    ):
                        outcome = await self._run_poll_iteration()
                        if outcome == "stopped":
                            return
                        if outcome == "retry":
                            await self._sleep_backoff()
                    else:
                        await self._sleep_backoff()
                    continue
                except NotimuxClientError as exc:
                    self.failures += 1
                    self.state.record_failure(
                        self.subscription_id,
                        str(exc),
                        terminal=self.failures >= _MAX_FAILURES_BEFORE_ERROR_STATUS,
                    )
                    if self.record.transport == "auto":
                        # One poll keeps delivery moving while push recovers.
                        outcome = await self._run_poll_iteration()
                        if outcome == "stopped":
                            return
                        if outcome == "retry":
                            await self._sleep_backoff()
                    else:
                        await self._sleep_backoff()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception(
                "notimux: subscription %s worker failed", self.subscription_id
            )
            self.state.record_failure(self.subscription_id, str(exc), terminal=True)
        finally:
            logger.info("notimux: subscription %s worker stopped", self.subscription_id)

    async def _run_poll_iteration(self) -> str:
        try:
            outcome = await self.poll_once()
            if outcome == "ok":
                self.failures = 0
            return outcome
        except NotimuxJsonRpcError as exc:
            if exc.code in _TERMINAL_JSONRPC_CODES:
                self.state.record_failure(
                    self.subscription_id,
                    f"notimux rejected subscription ({exc.code})",
                    terminal=True,
                )
                return "stopped"
            self.failures += 1
            self.state.record_failure(
                self.subscription_id,
                f"poll JSON-RPC error ({exc.code})",
                terminal=self.failures >= _MAX_FAILURES_BEFORE_ERROR_STATUS,
            )
            return "retry"
        except NotimuxClientError as exc:
            self.failures += 1
            self.state.record_failure(
                self.subscription_id,
                str(exc),
                terminal=self.failures >= _MAX_FAILURES_BEFORE_ERROR_STATUS,
            )
            return "retry"

    async def _sleep_backoff(self) -> None:
        try:
            await asyncio.wait_for(self.stopped.wait(), timeout=self._failure_delay())
        except TimeoutError:
            pass

    async def _sleep_quiet(self) -> None:
        try:
            await asyncio.wait_for(self.stopped.wait(), timeout=1.0)
        except TimeoutError:
            pass

    def stop(self) -> None:
        self.stopped.set()

    def status(self) -> WorkerStatus:
        return WorkerStatus(
            subscription_id=self.subscription_id,
            running=self.task is not None and not self.task.done(),
            transport=self.record.transport,
            consecutive_failures=self.failures,
            last_activity_at=self.last_activity_at,
        )


class SubscriptionSupervisor:
    """Owns the set of live workers for one connected adapter/profile."""

    def __init__(
        self,
        *,
        adapter: Any,
        client: NotimuxClient,
        state: StateStore,
        plugin_ctx: Any,
        heartbeat_ms: int = 30000,
        max_subscriptions: int = 64,
    ):
        self.adapter = adapter
        self.client = client
        self.state = state
        self.plugin_ctx = plugin_ctx
        self.heartbeat_ms = max(1000, int(heartbeat_ms))
        self.max_subscriptions = max(1, int(max_subscriptions))
        self.workers: dict[str, SubscriptionWorker] = {}
        self._target_locks: dict[tuple[str, str], asyncio.Lock] = {}

    def _lock_for(self, target: DeliveryTarget) -> asyncio.Lock:
        key = (target.kind, target.ref)
        lock = self._target_locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._target_locks[key] = lock
        return lock

    async def start(self) -> None:
        for record in self.state.list_subscriptions():
            if record.status == "active":
                self.start_worker(record)

    async def stop(self) -> None:
        for worker in list(self.workers.values()):
            worker.stop()
        tasks = [worker.task for worker in self.workers.values() if worker.task]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self.workers.clear()
        self._target_locks.clear()

    def start_worker(self, record: SubscriptionRecord) -> SubscriptionWorker:
        existing = self.workers.get(record.subscription_id)
        if existing is not None and existing.task is not None and not existing.task.done():
            return existing

        target = DeliveryTarget(kind=record.target_kind, ref=record.target_ref)
        worker = SubscriptionWorker(
            record=record,
            client=self.client,
            state=self.state,
            adapter=self.adapter,
            plugin_ctx=self.plugin_ctx,
            target_lock=self._lock_for(target),
            heartbeat_ms=self.heartbeat_ms,
        )
        worker.task = asyncio.create_task(
            worker.run(), name=f"notimux-subscription-{record.subscription_id}"
        )
        self.workers[record.subscription_id] = worker
        return worker

    async def reload_subscription(self, record: SubscriptionRecord) -> None:
        await self.stop_worker(record.subscription_id)
        if record.status == "active":
            self.start_worker(record)

    async def stop_worker(self, subscription_id: str) -> None:
        worker = self.workers.pop(subscription_id, None)
        if worker is None:
            return
        worker.stop()
        if worker.task is not None:
            await asyncio.gather(worker.task, return_exceptions=True)

    async def pause_subscription(self, subscription_id: str) -> None:
        self.state.pause_subscription(subscription_id)
        await self.stop_worker(subscription_id)

    async def remove_subscription(self, subscription_id: str) -> bool:
        await self.stop_worker(subscription_id)
        return self.state.remove_subscription(subscription_id)

    def active_count(self) -> int:
        return sum(
            1 for worker in self.workers.values()
            if worker.task is not None and not worker.task.done()
        )

    def status_snapshot(self) -> dict[str, Any]:
        return {
            "active_workers": self.active_count(),
            "heartbeat_ms": self.heartbeat_ms,
            "max_subscriptions": self.max_subscriptions,
            "workers": {
                subscription_id: worker.status().to_mapping()
                for subscription_id, worker in self.workers.items()
            },
        }
