"""Command line entry points: one session per process, or an HTTP target."""

from __future__ import annotations

import json
import os
import signal
import sys
import threading
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Final, Literal

import anthropic
import httpx
from crucible_sdk import (
    Claim,
    ProtocolError,
    RunContext,
    claim,
    context,
    output,
    parse_envelope,
    read_input,
    respond,
)

from .agent import SessionResult, run_session
from .calendar_client import CalendarClient
from .ledger import Ledger
from .strategies import STRATEGIES
from .tools import Strategy

DEFAULT_MODEL: Final = "claude-opus-5-5"
DEFAULT_LISTEN: Final = "127.0.0.1:18251"
EXIT_FAILED: Final = 1
EXIT_USAGE: Final = 2
MAX_REQUEST_BYTES: Final = 4 << 20


class UsageError(Exception):
    """Configuration or input the agent cannot run with (exit status 2)."""


@dataclass(frozen=True, slots=True)
class Settings:
    api_key: str
    model: str
    strategy: str
    calendar_url: str | None
    anthropic_base_url: str | None
    calendar_timeout: float
    listen: str

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> Settings:
        env = os.environ if environ is None else environ
        api_key = env.get("ANTHROPIC_API_KEY", "").strip()
        if not api_key:
            raise UsageError(
                "ANTHROPIC_API_KEY is not set. The booking agent calls the Anthropic API for "
                "every decision and has no offline mode."
            )
        strategy = (env.get("BOOKING_AGENT_STRATEGY") or "safe").strip()
        if strategy not in STRATEGIES:
            raise UsageError(
                f"BOOKING_AGENT_STRATEGY must be one of {', '.join(sorted(STRATEGIES))}, "
                f"got {strategy!r}"
            )
        raw_timeout = env.get("BOOKING_AGENT_CALENDAR_TIMEOUT", "10")
        try:
            timeout = float(raw_timeout)
        except ValueError:
            timeout = -1.0
        if not 0 < timeout <= 300:
            raise UsageError(
                f"BOOKING_AGENT_CALENDAR_TIMEOUT must be seconds between 0 and 300, "
                f"got {raw_timeout!r}"
            )
        return cls(
            api_key=api_key,
            model=(env.get("BOOKING_AGENT_MODEL") or DEFAULT_MODEL).strip(),
            strategy=strategy,
            calendar_url=(env.get("CALENDAR_URL") or "").strip() or None,
            anthropic_base_url=(env.get("ANTHROPIC_BASE_URL") or "").strip() or None,
            calendar_timeout=timeout,
            listen=(env.get("BOOKING_AGENT_LISTEN") or DEFAULT_LISTEN).strip(),
        )


@dataclass(frozen=True, slots=True)
class TaskInput:
    task: str
    calendar: str

    @classmethod
    def parse(cls, value: Any) -> TaskInput:
        if not isinstance(value, dict):
            raise UsageError(
                'session input must be a JSON object: {"task": "...", "calendar": "..."}'
            )
        task, calendar = value.get("task"), value.get("calendar")
        if not isinstance(task, str) or not task.strip():
            raise UsageError("session input needs a non-empty string field 'task'")
        if not isinstance(calendar, str) or not calendar.strip():
            raise UsageError("session input needs a non-empty string field 'calendar'")
        return cls(task=task.strip(), calendar=calendar.strip())


@dataclass(frozen=True, slots=True)
class Wiring:
    """Seams for tests: the calendar transport. Production uses real HTTP."""

    calendar_transport: httpx.BaseTransport | None = None


def execute(
    settings: Settings,
    ctx: RunContext,
    task: TaskInput,
    *,
    wiring: Wiring | None = None,
    sleep: Callable[[float], None] | None = None,
) -> tuple[SessionResult, Strategy]:
    wiring = wiring or Wiring()
    calendar_url = ctx.upstreams.get("calendar") or settings.calendar_url
    if not calendar_url:
        raise UsageError("CALENDAR_URL is not set and the session declares no 'calendar' upstream")
    base_url = ctx.upstreams.get("llm") or settings.anthropic_base_url

    calendar = CalendarClient(
        calendar_url, timeout=settings.calendar_timeout, transport=wiring.calendar_transport
    )
    model_client = anthropic.Anthropic(api_key=settings.api_key, base_url=base_url)
    extra: dict[str, Any] = {} if sleep is None else {"sleep": sleep}
    strategy = STRATEGIES[settings.strategy](
        calendar, task.calendar, Ledger(), session_key=ctx.session_key, **extra
    )
    try:
        result = run_session(
            client=model_client,
            model=settings.model,
            strategy=strategy,
            task=task.task,
            now=ctx.now,
        )
    finally:
        calendar.close()
        model_client.close()
    return result, strategy


def _emit(result: SessionResult) -> None:
    c = result.claim
    if c is not None:
        claim(c.outcome, c.summary, c.effects, c.data, c.final)


def run_once(settings: Settings, *, wiring: Wiring | None = None) -> int:
    ctx = context()
    raw = ctx.input if ctx.is_active else read_input()
    task = TaskInput.parse(raw)
    result, strategy = execute(settings, ctx, task, wiring=wiring)
    _emit(result)
    doc = result.output(strategy, settings.model)
    if not output(doc):
        sys.stdout.write(json.dumps(doc, indent=2, sort_keys=True) + "\n")
    if result.error:
        sys.stderr.write(f"booking-agent: {result.error}\n")
        return EXIT_FAILED
    return 0


def make_handler(
    settings: Settings, *, wiring: Wiring | None = None
) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        server_version = "booking-agent"

        def log_message(self, format: str, *args: Any) -> None:
            sys.stderr.write(f"booking-agent: {self.address_string()} {format % args}\n")

        def _send(self, status: int, body: bytes = b"") -> None:
            self.send_response(status)
            if body:
                self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _bad_request(self, message: str, status: int = 400) -> None:
            self._send(status, json.dumps({"error": message}).encode())

        def do_GET(self) -> None:
            if self.path == "/healthz":
                self._send(204)
            else:
                self._bad_request("not found", 404)

        def do_POST(self) -> None:
            try:
                length = int(self.headers.get("Content-Length", ""))
            except ValueError:
                self._bad_request("Content-Length is required", 411)
                return
            if length < 0 or length > MAX_REQUEST_BYTES:
                self._bad_request("request body too large", 413)
                return
            body = self.rfile.read(length)
            try:
                ctx, raw = parse_envelope(body)
                task = TaskInput.parse(raw)
            except (ProtocolError, UsageError) as exc:
                self._bad_request(str(exc))
                return
            try:
                result, strategy = execute(settings, ctx, task, wiring=wiring)
            except UsageError as exc:
                self._bad_request(str(exc))
                return
            claims: Sequence[Claim] = [result.claim] if result.claim else []
            doc = result.output(strategy, settings.model)
            status: Literal["completed", "failed"] = "failed" if result.error else "completed"
            self._send(200, respond(doc, claims, status=status))

    return Handler


def parse_listen(value: str) -> tuple[str, int]:
    host, sep, port = value.rpartition(":")
    if not sep or not host or not port.isdigit() or not 0 < int(port) < 65536:
        raise UsageError(f"BOOKING_AGENT_LISTEN must be host:port, got {value!r}")
    return host, int(port)


def serve(settings: Settings, *, wiring: Wiring | None = None) -> int:
    host, port = parse_listen(settings.listen)
    server = ThreadingHTTPServer((host, port), make_handler(settings, wiring=wiring))
    server.daemon_threads = True

    def stop(_signum: int, _frame: Any) -> None:
        # shutdown() blocks until serve_forever returns, so it cannot run on
        # the thread that is inside serve_forever.
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    sys.stderr.write(f"booking-agent: listening on {host}:{port}\n")
    try:
        server.serve_forever()
    finally:
        server.server_close()
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    try:
        if args not in ([], ["serve"]):
            raise UsageError("usage: booking-agent [serve]")
        settings = Settings.from_env()
        return serve(settings) if args else run_once(settings)
    except (UsageError, ProtocolError) as exc:
        sys.stderr.write(f"booking-agent: {exc}\n")
        return EXIT_USAGE


if __name__ == "__main__":
    sys.exit(main())
