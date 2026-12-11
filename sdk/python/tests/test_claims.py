from __future__ import annotations

import json
import os
import tempfile
import threading
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from crucible_sdk import Claim, Effect, ProtocolError, claim
from crucible_sdk import claims as claims_module

json_scalars = (
    st.none()
    | st.booleans()
    | st.integers()
    | st.floats(allow_nan=False, allow_infinity=False)
    | st.text()
)
json_values = st.recursive(
    json_scalars,
    lambda inner: st.lists(inner, max_size=4) | st.dictionaries(st.text(), inner, max_size=4),
    max_leaves=12,
)
json_objects = st.dictionaries(st.text(), json_values, max_size=4)

outcomes = st.sampled_from(["success", "failure", "partial", "pending", "unknown"])
effects = st.builds(
    Effect,
    kind=st.sampled_from(["create", "update", "delete", "action"]),
    resource=st.text(min_size=1),
    id=st.none() | st.text(),
    attributes=st.none() | json_objects,
)
claim_objects = st.builds(
    Claim,
    outcome=outcomes,
    summary=st.none() | st.text(),
    effects=st.lists(effects, max_size=3).map(tuple),
    data=st.none() | json_objects,
    final=st.booleans(),
)


@given(claim_objects)
def test_claim_line_is_one_ascii_line_that_round_trips(c: Claim) -> None:
    line = claims_module.claim_line(c)
    assert line.endswith("\n")
    assert line.isascii()
    # A claim must be exactly one line for any reader, including ones that
    # split on Unicode line separators.
    assert len(line.splitlines()) == 1
    assert json.loads(line) == c.to_dict()


@given(st.lists(claim_objects, min_size=1, max_size=6))
@settings(deadline=None)
def test_appended_claims_read_back_in_order(items: list[Claim]) -> None:
    with tempfile.TemporaryDirectory() as d:
        path = os.path.join(d, "claims.jsonl")
        for c in items:
            claims_module.append_line(path, claims_module.claim_line(c))
        with open(path, "rb") as fh:
            lines = fh.read().split(b"\n")
    assert lines[-1] == b""
    assert [json.loads(raw) for raw in lines[:-1]] == [c.to_dict() for c in items]


def test_claim_is_inert_outside_crucible(tmp_path: Path) -> None:
    assert claim("success", "booked", final=True) is False


def test_claim_validates_even_when_inactive() -> None:
    with pytest.raises(ValueError, match="outcome"):
        claim("done")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="kind"):
        Effect(kind="upsert", resource="event")  # type: ignore[arg-type]


def test_claim_rejects_values_json_cannot_carry() -> None:
    with pytest.raises(ValueError, match="serialisable"):
        claim("success", data={"when": object()})
    with pytest.raises(ValueError, match="serialisable"):
        claim("success", data={"x": float("nan")})


def test_claim_appends_a_line_with_effects(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    path = tmp_path / "claims.jsonl"
    monkeypatch.setenv("CRUCIBLE_PROTOCOL", "1")
    monkeypatch.setenv("CRUCIBLE_CLAIMS_FILE", str(path))
    assert claim("partial", "one of two", effects=[Effect("create", "event", "evt_1")], final=False)
    assert claim("success", "all done", data={"attempts": 2}, final=True)
    first, second = (json.loads(x) for x in path.read_text().splitlines())
    assert first == {
        "outcome": "partial",
        "summary": "one of two",
        "effects": [{"kind": "create", "resource": "event", "id": "evt_1"}],
        "final": False,
    }
    assert second == {
        "outcome": "success",
        "summary": "all done",
        "data": {"attempts": 2},
        "final": True,
    }


def test_claim_is_flushed_to_disk_before_returning(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    synced: list[int] = []
    real_fsync = os.fsync

    def recording_fsync(fd: int) -> None:
        synced.append(fd)
        real_fsync(fd)

    monkeypatch.setattr(os, "fsync", recording_fsync)
    monkeypatch.setenv("CRUCIBLE_PROTOCOL", "1")
    monkeypatch.setenv("CRUCIBLE_CLAIMS_FILE", str(tmp_path / "c.jsonl"))
    claim("success")
    assert len(synced) == 1


def test_active_without_claims_file_is_a_protocol_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CRUCIBLE_PROTOCOL", "1")
    with pytest.raises(ProtocolError, match="CRUCIBLE_CLAIMS_FILE"):
        claim("success")


def test_concurrent_claims_never_interleave(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    path = tmp_path / "claims.jsonl"
    monkeypatch.setenv("CRUCIBLE_PROTOCOL", "1")
    monkeypatch.setenv("CRUCIBLE_CLAIMS_FILE", str(path))
    payload = "x" * 4000  # large enough that a torn write would be visible

    def worker(n: int) -> None:
        for i in range(25):
            claim("pending", data={"worker": n, "i": i, "pad": payload})

    threads = [threading.Thread(target=worker, args=(n,)) for n in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    rows: list[dict[str, Any]] = [json.loads(line) for line in path.read_text().splitlines()]
    assert len(rows) == 200
    seen = {(r["data"]["worker"], r["data"]["i"]) for r in rows}
    assert len(seen) == 200
