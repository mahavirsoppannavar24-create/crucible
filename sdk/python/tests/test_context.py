from __future__ import annotations

import io
import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

import crucible_sdk
from crucible_sdk import ProtocolError, RunContext, context, output, read_input


class CountingStream(io.StringIO):
    def __init__(self, text: str) -> None:
        super().__init__(text)
        self.reads = 0

    def read(self, size: int | None = -1) -> str:
        self.reads += 1
        return super().read(size)


def activate(monkeypatch: pytest.MonkeyPatch, **extra: str) -> None:
    env = {
        "CRUCIBLE_PROTOCOL": "1",
        "CRUCIBLE_RUN_ID": "20261210T161900Z-7f3a9c21",
        "CRUCIBLE_SCENARIO": "book-under-timeout",
        "CRUCIBLE_TRIAL": "3",
        "CRUCIBLE_SESSION": "booker#1",
        "CRUCIBLE_SESSION_NAME": "booker",
        "CRUCIBLE_SESSION_REPLICA": "1",
        "CRUCIBLE_SEED": "0x00000000000000ff",
        "CRUCIBLE_NOW": "2026-12-10T16:19:00Z",
        "CRUCIBLE_DEADLINE": "2026-12-10T16:24:00Z",
        "CRUCIBLE_UPSTREAMS": '{"calendar": "http://127.0.0.1:53211"}',
        "TRACEPARENT": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
    }
    env.update(extra)
    for k, v in env.items():
        monkeypatch.setenv(k, v)


def test_inactive_context_has_no_values_and_never_reads_stdin(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stdin = CountingStream('{"a": 1}')
    monkeypatch.setattr("sys.stdin", stdin)
    ctx = context()
    assert ctx.is_active is False
    assert ctx.run_id is None and ctx.trial is None and ctx.seed is None and ctx.now is None
    assert dict(ctx.upstreams) == {}
    assert ctx.input is None
    assert stdin.reads == 0


def test_active_context_parses_every_variable(monkeypatch: pytest.MonkeyPatch) -> None:
    activate(monkeypatch)
    ctx = context()
    assert ctx.is_active
    assert ctx.run_id == "20261210T161900Z-7f3a9c21"
    assert ctx.scenario == "book-under-timeout"
    assert (ctx.trial, ctx.session_key, ctx.session_name, ctx.session_replica) == (
        3,
        "booker#1",
        "booker",
        1,
    )
    assert ctx.seed == 255
    assert ctx.now == datetime(2026, 12, 10, 16, 19, tzinfo=UTC)
    assert ctx.deadline == datetime(2026, 12, 10, 16, 24, tzinfo=UTC)
    assert ctx.upstream("calendar") == "http://127.0.0.1:53211"
    assert ctx.traceparent is not None and ctx.traceparent.startswith("00-")


def test_unknown_upstream_names_the_declared_ones(monkeypatch: pytest.MonkeyPatch) -> None:
    activate(monkeypatch)
    with pytest.raises(KeyError, match="calendar"):
        context().upstream("billing")


def test_input_is_read_lazily_once(monkeypatch: pytest.MonkeyPatch) -> None:
    activate(monkeypatch)
    stdin = CountingStream('{"request": "Book a sync"}')
    ctx = RunContext.from_environ(stdin=stdin)
    assert stdin.reads == 0
    assert ctx.input == {"request": "Book a sync"}
    assert ctx.input == {"request": "Book a sync"}
    assert stdin.reads == 1


def test_context_is_cached_until_refreshed(monkeypatch: pytest.MonkeyPatch) -> None:
    first = context()
    activate(monkeypatch)
    assert context() is first
    assert context(refresh=True).is_active


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("CRUCIBLE_PROTOCOL", "2"),
        ("CRUCIBLE_TRIAL", "three"),
        ("CRUCIBLE_SESSION_REPLICA", "x"),
        ("CRUCIBLE_SEED", "0xzz"),
        ("CRUCIBLE_NOW", "yesterday"),
        ("CRUCIBLE_DEADLINE", "soon"),
        ("CRUCIBLE_UPSTREAMS", "not json"),
        ("CRUCIBLE_UPSTREAMS", '["calendar"]'),
        ("CRUCIBLE_UPSTREAMS", '{"calendar": 1}'),
    ],
)
def test_malformed_variables_are_refused_naming_the_variable(
    monkeypatch: pytest.MonkeyPatch, name: str, value: str
) -> None:
    activate(monkeypatch)
    monkeypatch.setenv(name, value)
    with pytest.raises(ProtocolError, match=name):
        RunContext.from_environ()


def test_read_input_handles_empty_and_malformed_streams() -> None:
    assert read_input(io.StringIO("  \n")) is None
    assert read_input(io.StringIO("[1, 2]")) == [1, 2]
    with pytest.raises(ProtocolError, match="not valid JSON"):
        read_input(io.StringIO("{"))


def test_output_is_inert_outside_crucible() -> None:
    assert output({"ok": True}) is False


def test_output_writes_atomically(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    target = tmp_path / "out.json"
    monkeypatch.setenv("CRUCIBLE_PROTOCOL", "1")
    monkeypatch.setenv("CRUCIBLE_OUTPUT_FILE", str(target))
    assert output({"booked": ["evt_1"], "note": "café"})
    assert json.loads(target.read_text()) == {"booked": ["evt_1"], "note": "café"}
    assert output({"second": True})
    assert json.loads(target.read_text()) == {"second": True}
    assert [p.name for p in tmp_path.iterdir()] == ["out.json"]


def test_output_failure_leaves_no_partial_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    target = tmp_path / "out.json"
    target.write_text('{"previous": true}')
    monkeypatch.setenv("CRUCIBLE_PROTOCOL", "1")
    monkeypatch.setenv("CRUCIBLE_OUTPUT_FILE", str(target))
    with pytest.raises(ValueError, match="serialisable"):
        output({"bad": object()})
    assert json.loads(target.read_text()) == {"previous": True}
    assert [p.name for p in tmp_path.iterdir()] == ["out.json"]


def test_active_without_output_file_is_a_protocol_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CRUCIBLE_PROTOCOL", "1")
    with pytest.raises(ProtocolError, match="CRUCIBLE_OUTPUT_FILE"):
        output({})


def test_version_is_exported() -> None:
    assert crucible_sdk.__version__
