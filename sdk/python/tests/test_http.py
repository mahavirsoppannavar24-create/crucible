from __future__ import annotations

import contextlib
import json
from datetime import UTC, datetime
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from crucible_sdk import Claim, Effect, ProtocolError, parse_envelope, respond

ENVELOPE = {
    "crucible": {
        "protocol": "1",
        "run": "20261210T161900Z-7f3a9c21",
        "scenario": "concurrent-booking",
        "trial": 3,
        "session": {"key": "booker#0", "name": "booker", "replica": 0},
        "seed": "0x0000000000000010",
        "now": "2026-12-10T16:19:00Z",
        "upstreams": {"calendar": "http://127.0.0.1:53211"},
        "deadline": "2026-12-10T16:24:00Z",
    },
    "input": {"request": "Book a sync"},
}


def test_parse_envelope_returns_context_and_input() -> None:
    ctx, payload = parse_envelope(json.dumps(ENVELOPE).encode())
    assert ctx.is_active
    assert (ctx.run_id, ctx.scenario, ctx.trial) == (
        "20261210T161900Z-7f3a9c21",
        "concurrent-booking",
        3,
    )
    assert (ctx.session_key, ctx.session_name, ctx.session_replica) == ("booker#0", "booker", 0)
    assert ctx.seed == 16
    assert ctx.now == datetime(2026, 12, 10, 16, 19, tzinfo=UTC)
    assert ctx.upstream("calendar") == "http://127.0.0.1:53211"
    assert payload == {"request": "Book a sync"}
    assert ctx.input == payload


@pytest.mark.parametrize(
    "body",
    [
        b"",
        b"not json",
        b"[]",
        b'{"input": 1}',
        b'{"crucible": []}',
        b'{"crucible": {"protocol": "2"}}',
        b'{"crucible": {"protocol": "1", "trial": "3"}}',
        b'{"crucible": {"protocol": "1", "upstreams": {"calendar": 5}}}',
        b'{"crucible": {"protocol": "1", "now": "later"}}',
        b"\xff\xfe",
    ],
)
def test_parse_envelope_refuses_what_it_does_not_understand(body: bytes) -> None:
    with pytest.raises(ProtocolError):
        parse_envelope(body)


@given(st.binary(max_size=300))
def test_parse_envelope_only_ever_raises_protocol_error(body: bytes) -> None:
    with contextlib.suppress(ProtocolError):
        parse_envelope(body)


def test_respond_encodes_output_claims_and_status() -> None:
    body = respond(
        {"booked": True},
        [
            Claim("success", "done", effects=[Effect("create", "event", "evt_1")], final=True),
            {"outcome": "unknown"},
        ],
        "completed",
    )
    assert body.endswith(b"}") and b"\n" not in body
    doc: dict[str, Any] = json.loads(body)
    assert doc["status"] == "completed"
    assert doc["output"] == {"booked": True}
    assert doc["claims"][0]["effects"] == [{"kind": "create", "resource": "event", "id": "evt_1"}]
    assert doc["claims"][1] == {"outcome": "unknown"}


def test_respond_defaults_and_validation() -> None:
    assert json.loads(respond()) == {"output": None, "claims": [], "status": "completed"}
    with pytest.raises(ValueError, match="status"):
        respond(None, (), "crashed")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="outcome"):
        respond(None, [{"outcome": "great"}])
