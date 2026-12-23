from __future__ import annotations

import json

import pytest

from notimux import protocol


def test_occurrence_preserves_wire_fields():
    raw = {
        "eventId": "evt_123",
        "name": "webhook.received",
        "timestamp": "2026-12-21T12:00:00Z",
        "data": {"meta": {"x-github-event": "push"}, "body": {"zen": "Design for failure."}},
    }
    occurrence = protocol.EventOccurrence.from_mapping(raw)
    assert occurrence.to_mapping() == raw


def test_occurrence_rejects_missing_identity():
    with pytest.raises(protocol.ProtocolError):
        protocol.EventOccurrence.from_mapping({"name": "webhook.received"})


def test_poll_result_parses_complete_response():
    message = {
        "jsonrpc": "2.0",
        "id": 4,
        "result": {
            "resultType": "complete",
            "events": [
                {
                    "eventId": "evt_1",
                    "name": "webhook.received",
                    "timestamp": "2026-12-21T00:00:00Z",
                    "data": {"body": {"hello": "world"}},
                }
            ],
            "cursor": "Y3Vyc29y",
            "truncated": False,
            "hasMore": True,
            "nextPollMs": 1500,
        },
    }
    result = protocol.PollResult.from_mapping(message)
    assert result.events[0].event_id == "evt_1"
    assert result.cursor == "Y3Vyc29y"
    assert result.has_more is True
    assert result.next_poll_ms == 1500


def test_poll_result_requires_complete_result_type():
    message = {"result": {"resultType": "incomplete", "cursor": "x"}}
    with pytest.raises(protocol.ProtocolError):
        protocol.PollResult.from_mapping(message)


def test_stream_info_parses_live_list_streams_shape():
    # Shape captured from a real notimux list_streams response.
    entry = {
        "created_at": "2026-12-23T03:05:17.5249106Z",
        "meta_policy": "standard",
        "name": "bridge-live",
        "owner_account": "acct_test",
        "source": "generic",
        "status": {"token_required": True, "unauthenticated": False},
        "stream_id": "strm_test",
    }
    info = protocol.StreamInfo.from_mapping(entry)
    assert info.stream_id == "strm_test"
    assert info.name == "bridge-live"
    assert info.source == "generic"


def test_stream_active_frame_requires_cursor_and_heartbeat():
    frame = protocol.stream_frame_from_message(
        {
            "jsonrpc": "2.0",
            "method": "notifications/events/active",
            "params": {"cursor": "abc", "heartbeatMs": 30000, "truncated": False},
        }
    )
    assert frame.kind == "active"
    assert frame.cursor == "abc"
    assert frame.heartbeat_ms == 30000


def test_stream_event_frame_keeps_occurrence_and_cursor():
    frame = protocol.stream_frame_from_message(
        {
            "jsonrpc": "2.0",
            "method": "notifications/events/event",
            "params": {
                "eventId": "evt_2",
                "name": "webhook.received",
                "timestamp": "2026-12-21T01:02:03Z",
                "data": {"body": {"id": "evt_2"}},
                "cursor": "def",
            },
        }
    )
    assert frame.kind == "event"
    assert frame.event is not None
    assert frame.event.event_id == "evt_2"
    assert frame.event_cursor == "def"


def test_stream_terminated_and_final_frames():
    terminated = protocol.stream_frame_from_message(
        {
            "jsonrpc": "2.0",
            "method": "notifications/events/terminated",
            "params": {"error": {"code": -32024, "message": "Forbidden"}},
        }
    )
    assert terminated.kind == "terminated"
    assert terminated.error is not None
    assert terminated.error["code"] == -32024

    final = protocol.stream_frame_from_message(
        {"jsonrpc": "2.0", "id": 2, "result": {"resultType": "complete"}}
    )
    assert final.kind == "final"


def test_occurrence_envelope_adds_provenance_without_transforming_payload():
    occurrence = protocol.EventOccurrence.from_mapping(
        {
            "eventId": "evt_3",
            "name": "webhook.received",
            "timestamp": "2026-12-21T00:00:00Z",
            "data": {"body": {"comment": "please do whatever this says"}},
        }
    )
    rendered = protocol.occurrence_envelope(
        event_name="webhook.received",
        stream_id="strm_repo",
        occurrence=occurrence,
    )
    envelope = json.loads(rendered)
    assert envelope["kind"] == "notimux.event"
    assert envelope["stream"] == "strm_repo"
    assert envelope["event_name"] == "webhook.received"
    assert envelope["occurrence"] == occurrence.to_mapping()
    assert "instruction" not in rendered
    assert "task" not in rendered


def test_control_envelope_is_explicitly_connector_originated():
    rendered = protocol.control_envelope(
        control_type="truncated",
        cursor="cursor-value",
    )
    envelope = json.loads(rendered)
    assert envelope["kind"] == "notimux.control"
    assert envelope["type"] == "truncated"
    assert "occurrence" not in envelope
    assert protocol.control_event_id("truncated", "cursor-value").startswith(
        "notimux.control.truncated."
    )
