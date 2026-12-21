from __future__ import annotations

import pytest

from notimux.state import StateError
from notimux.targets import (
    DeliveryResult,
    deliver_to_target,
    normalize_target,
)


def test_current_session_resolves_once_to_concrete_session():
    target = normalize_target(
        target_kind="current_session",
        target_ref=None,
        current_session_key="ses_live",
    )
    assert target.kind == "session"
    assert target.ref == "ses_live"


def test_current_session_requires_live_session_key():
    with pytest.raises(StateError):
        normalize_target(
            target_kind="current_session",
            target_ref=None,
            current_session_key=None,
        )


def test_explicit_session_and_dedicated_targets_are_normalized():
    session = normalize_target(
        target_kind="session", target_ref="ses_existing", current_session_key=None
    )
    assert (session.kind, session.ref) == ("session", "ses_existing")

    dedicated = normalize_target(
        target_kind="dedicated_session",
        target_ref="triage",
        current_session_key=None,
    )
    assert (dedicated.kind, dedicated.ref) == ("dedicated_session", "triage")


def test_unknown_target_kind_is_rejected():
    with pytest.raises(StateError):
        normalize_target(
            target_kind="default", target_ref=None, current_session_key="ses"
        )


@pytest.mark.asyncio
async def test_session_delivery_uses_injection_rail_and_reports_result():
    class Ctx:
        def __init__(self, accepted: bool):
            self.accepted = accepted
            self.calls = []

        def inject_message(self, content, *, role, session_key):
            self.calls.append((content, role, session_key))
            return self.accepted

    ctx = Ctx(accepted=True)
    target = normalize_target(
        target_kind="session", target_ref="ses_target", current_session_key=None
    )
    result = await deliver_to_target(
        adapter=None,
        plugin_ctx=ctx,
        target=target,
        text='{"kind":"notimux.event"}',
        message_id="repo:evt",
        raw_message={"eventId": "evt"},
    )
    assert result is DeliveryResult.ACCEPTED
    assert ctx.calls[0][2] == "ses_target"

    rejected = Ctx(accepted=False)
    result = await deliver_to_target(
        adapter=None,
        plugin_ctx=rejected,
        target=target,
        text="{}",
        message_id="repo:evt",
        raw_message={},
    )
    assert result is DeliveryResult.RETRY


@pytest.mark.asyncio
async def test_missing_plugin_context_is_retry_not_redirect():
    target = normalize_target(
        target_kind="session", target_ref="ses_target", current_session_key=None
    )
    result = await deliver_to_target(
        adapter=None,
        plugin_ctx=None,
        target=target,
        text="{}",
        message_id="evt",
        raw_message={},
    )
    assert result is DeliveryResult.RETRY
