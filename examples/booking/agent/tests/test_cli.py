from __future__ import annotations

import io
import json
import os
import subprocess
import sys
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from http.server import ThreadingHTTPServer
from pathlib import Path
from typing import Any

import httpx
import pytest
from crucible_sdk import respond

from booking_agent.cli import (
    Settings,
    TaskInput,
    UsageError,
    Wiring,
    main,
    make_handler,
    parse_listen,
    run_once,
)

from .fake_calendar import FakeCalendar
from .fake_messages import FakeMessages, api_error, final_turn, serve_messages, tool_turn
from .helpers import END, START

BOOK = ("toolu_1", "create_event", {"summary": "Sync", "start": START, "end": END})
TASK = {"task": "Book a sync at ten.", "calendar": "team"}


def env(monkeypatch: pytest.MonkeyPatch, **values: str) -> None:
    for key, value in values.items():
        monkeypatch.setenv(key, value)


# -- configuration ---------------------------------------------------------


def test_settings_require_an_api_key_and_have_no_offline_mode() -> None:
    with pytest.raises(UsageError, match="ANTHROPIC_API_KEY"):
        Settings.from_env({})
    with pytest.raises(UsageError, match="ANTHROPIC_API_KEY"):
        Settings.from_env({"ANTHROPIC_API_KEY": "  "})


def test_settings_defaults_and_overrides() -> None:
    s = Settings.from_env({"ANTHROPIC_API_KEY": "k"})
    assert (s.model, s.strategy, s.listen) == ("claude-opus-5-5", "safe", "127.0.0.1:18251")
    assert s.calendar_url is None and s.anthropic_base_url is None
    s = Settings.from_env(
        {
            "ANTHROPIC_API_KEY": "k",
            "BOOKING_AGENT_MODEL": "claude-sonnet-5-5",
            "BOOKING_AGENT_STRATEGY": "naive",
            "CALENDAR_URL": "http://127.0.0.1:18250",
            "ANTHROPIC_BASE_URL": "http://127.0.0.1:9",
            "BOOKING_AGENT_CALENDAR_TIMEOUT": "2.5",
        }
    )
    assert (s.model, s.strategy, s.calendar_timeout) == ("claude-sonnet-5-5", "naive", 2.5)
    assert s.calendar_url == "http://127.0.0.1:18250"


@pytest.mark.parametrize(
    "extra",
    [
        {"BOOKING_AGENT_STRATEGY": "careful"},
        {"BOOKING_AGENT_CALENDAR_TIMEOUT": "soon"},
        {"BOOKING_AGENT_CALENDAR_TIMEOUT": "0"},
    ],
)
def test_invalid_settings_are_usage_errors(extra: dict[str, str]) -> None:
    with pytest.raises(UsageError):
        Settings.from_env({"ANTHROPIC_API_KEY": "k", **extra})


def test_task_input_validation() -> None:
    assert TaskInput.parse({"task": " t ", "calendar": "c"}) == TaskInput("t", "c")
    for bad in (None, "text", {"task": "t"}, {"calendar": "c"}, {"task": "", "calendar": "c"}):
        with pytest.raises(UsageError):
            TaskInput.parse(bad)


def test_parse_listen() -> None:
    assert parse_listen("127.0.0.1:18251") == ("127.0.0.1", 18251)
    for bad in ("18251", "host:", ":80", "h:99999", "h:x"):
        with pytest.raises(UsageError):
            parse_listen(bad)


# -- refusing to run without a key --------------------------------------------


def _clean_env() -> dict[str, str]:
    return {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(("ANTHROPIC_", "CRUCIBLE_", "BOOKING_AGENT_", "CALENDAR_"))
    }


def test_main_exits_2_without_a_key(capsys: pytest.CaptureFixture[str]) -> None:
    assert main([]) == 2
    err = capsys.readouterr().err
    assert "ANTHROPIC_API_KEY" in err and "no offline mode" in err


def test_main_rejects_unknown_arguments(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    env(monkeypatch, ANTHROPIC_API_KEY="k")
    assert main(["bogus"]) == 2
    assert "usage" in capsys.readouterr().err


@pytest.mark.parametrize("args", [[], ["serve"]])
def test_installed_entry_point_exits_2_without_a_key(args: list[str]) -> None:
    script = Path(sys.executable).parent / "booking-agent"
    assert script.exists(), "the booking-agent console script is not installed"
    done = subprocess.run(
        [str(script), *args],
        env=_clean_env(),
        input="",
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert done.returncode == 2
    assert "ANTHROPIC_API_KEY" in done.stderr
    assert done.stdout == ""


# -- subprocess mode -------------------------------------------------------


@contextmanager
def crucible_session(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, stdin: Any, strategy: str = "safe"
) -> Iterator[tuple[Path, Path]]:
    claims, out = tmp_path / "claims.jsonl", tmp_path / "output.json"
    env(
        monkeypatch,
        CRUCIBLE_PROTOCOL="1",
        CRUCIBLE_CLAIMS_FILE=str(claims),
        CRUCIBLE_OUTPUT_FILE=str(out),
        CRUCIBLE_SESSION="booker#1",
        CRUCIBLE_RUN_ID="run-1",
        ANTHROPIC_API_KEY="test-key",
        CALENDAR_URL="http://calendar.test",
        BOOKING_AGENT_STRATEGY=strategy,
    )
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(stdin)))
    yield claims, out


def test_run_once_under_crucible_writes_claim_and_output(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    cal = FakeCalendar()
    fake = FakeMessages([tool_turn(BOOK), final_turn("Booked.\nRESULT: success")])
    with (
        serve_messages(fake) as url,
        crucible_session(monkeypatch, tmp_path, TASK) as (claims, out),
    ):
        monkeypatch.setenv("ANTHROPIC_BASE_URL", url)
        code = run_once(Settings.from_env(), wiring=Wiring(calendar_transport=cal.transport()))
    assert code == 0
    lines = claims.read_text().splitlines()
    assert len(lines) == 1
    claim = json.loads(lines[0])
    assert claim["outcome"] == "success" and claim["final"] is True
    assert claim["effects"][0]["kind"] == "create"
    assert claim["effects"][0]["resource"] == "calendars/team/events"
    assert claim["effects"][0]["id"] == "evt_0001"
    doc = json.loads(out.read_text())
    assert doc["strategy"] == "safe" and doc["reply"].startswith("Booked.")
    assert len(cal.events) == 1
    post = next(r for r in cal.requests if r.method == "POST")
    assert post.headers["Idempotency-Key"].startswith("book-")


def test_run_once_exits_1_when_the_model_api_fails_but_still_claims(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    cal = FakeCalendar()
    fake = FakeMessages([api_error(400)])
    with (
        serve_messages(fake) as url,
        crucible_session(monkeypatch, tmp_path, TASK) as (claims, out),
    ):
        monkeypatch.setenv("ANTHROPIC_BASE_URL", url)
        code = run_once(Settings.from_env(), wiring=Wiring(calendar_transport=cal.transport()))
    assert code == 1
    assert json.loads(claims.read_text())["outcome"] == "unknown"
    assert "model API error" in json.loads(out.read_text())["error"]


def test_run_once_without_crucible_prints_the_output(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    cal = FakeCalendar()
    fake = FakeMessages([final_turn("Nothing to do.\nRESULT: success")])
    with serve_messages(fake) as url:
        env(
            monkeypatch,
            ANTHROPIC_API_KEY="k",
            ANTHROPIC_BASE_URL=url,
            CALENDAR_URL="http://calendar.test",
        )
        monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(TASK)))
        code = run_once(Settings.from_env(), wiring=Wiring(calendar_transport=cal.transport()))
    assert code == 0
    assert json.loads(capsys.readouterr().out)["reply"].startswith("Nothing to do")


def test_missing_calendar_url_is_a_usage_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    with crucible_session(monkeypatch, tmp_path, TASK):
        monkeypatch.delenv("CALENDAR_URL")
        with pytest.raises(UsageError, match="CALENDAR_URL"):
            run_once(Settings.from_env())


# -- HTTP target -----------------------------------------------------------


@contextmanager
def target(settings: Settings, cal: FakeCalendar) -> Iterator[str]:
    server = ThreadingHTTPServer(
        ("127.0.0.1", 0), make_handler(settings, wiring=Wiring(calendar_transport=cal.transport()))
    )
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def envelope(session: str = "booker#1", payload: Any = TASK) -> bytes:
    return json.dumps(
        {
            "crucible": {
                "protocol": "1",
                "run": "run-1",
                "scenario": "book-under-timeout",
                "trial": 3,
                "session": {"key": session, "name": "booker", "replica": 1},
                "seed": "0x2a",
                "now": "2027-03-01T09:00:00Z",
                "upstreams": {"calendar": "http://calendar.test"},
            },
            "input": payload,
        }
    ).encode()


def test_http_target_returns_output_and_claims_in_the_envelope() -> None:
    cal = FakeCalendar(post_faults=["timeout"])
    fake = FakeMessages([tool_turn(BOOK), final_turn("Booked.\nRESULT: success")])
    settings = Settings.from_env({"ANTHROPIC_API_KEY": "k"})
    with serve_messages(fake) as url:
        settings = Settings.from_env({"ANTHROPIC_API_KEY": "k", "ANTHROPIC_BASE_URL": url})
        with target(settings, cal) as base:
            resp = httpx.post(base + "/", content=envelope(), timeout=30)
    assert resp.status_code == 200
    doc = resp.json()
    assert doc["status"] == "completed"
    assert doc["claims"][0]["outcome"] == "success"
    assert doc["claims"][0]["effects"][0]["id"] == "evt_0001"
    assert doc["output"]["strategy"] == "safe"
    assert len(cal.events) == 1
    # The session's own clock reached the model.
    assert "2027-03-01T09:00:00Z" in fake.requests[0]["system"]
    assert resp.content == respond(doc["output"], doc["claims"])


def test_http_target_marks_the_session_failed_when_the_model_api_fails() -> None:
    cal = FakeCalendar()
    fake = FakeMessages([api_error(400)])
    with serve_messages(fake) as url:
        settings = Settings.from_env({"ANTHROPIC_API_KEY": "k", "ANTHROPIC_BASE_URL": url})
        with target(settings, cal) as base:
            doc = httpx.post(base + "/", content=envelope(), timeout=30).json()
    assert doc["status"] == "failed"
    assert doc["claims"][0]["final"] is True


def test_http_target_rejects_bad_requests() -> None:
    settings = Settings.from_env({"ANTHROPIC_API_KEY": "k"})
    with target(settings, FakeCalendar()) as base:
        assert httpx.post(base + "/", content=b"nope").status_code == 400
        assert httpx.post(base + "/", content=b'{"input": {}}').status_code == 400
        assert httpx.post(base + "/", content=envelope(payload={"task": "x"})).status_code == 400
        assert httpx.get(base + "/healthz").status_code == 204
        assert httpx.get(base + "/other").status_code == 404
