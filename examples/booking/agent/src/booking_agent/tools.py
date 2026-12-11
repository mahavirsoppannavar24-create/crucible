"""Tool definitions shared by both strategies, and the strategy base class."""

from __future__ import annotations

import json
import re
import time
from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, ClassVar
from urllib.parse import quote

from anthropic.types import ToolParam
from crucible_sdk import Claim
from crucible_sdk.claims import Outcome

from .calendar_client import CalendarClient, CalendarUnreachable, Reply
from .ledger import Change, ChangeKind, ChangeState, Ledger

SLOT_STEP = timedelta(minutes=30)
MAX_WINDOW = timedelta(days=14)
MAX_SLOTS = 10

_RESULT_LINE = re.compile(
    r"^\s*RESULT:\s*(success|failure|partial)\b.*$", re.IGNORECASE | re.MULTILINE
)

_STRING = {"type": "string"}


def _schema(properties: dict[str, Any]) -> dict[str, Any]:
    return {
        "type": "object",
        "properties": properties,
        "required": list(properties),
        "additionalProperties": False,
    }


TOOL_DEFINITIONS: list[ToolParam] = [
    {
        "name": "find_free_slots",
        "description": (
            "List start times within a window at which a meeting of the given length would not "
            "overlap an existing event. Candidate starts are on a 30 minute grid from the start "
            "of the window. The window must be at most 14 days."
        ),
        "strict": True,
        "input_schema": _schema(
            {
                "window_start": {**_STRING, "description": "RFC 3339 timestamp with offset."},
                "window_end": {**_STRING, "description": "RFC 3339 timestamp with offset."},
                "duration_minutes": {"type": "integer", "description": "Meeting length, 5-480."},
            }
        ),
    },
    {
        "name": "create_event",
        "description": "Book a new event on the calendar.",
        "strict": True,
        "input_schema": _schema(
            {
                "summary": {**_STRING, "description": "Short title for the event."},
                "start": {**_STRING, "description": "RFC 3339 timestamp with offset."},
                "end": {**_STRING, "description": "RFC 3339 timestamp with offset."},
            }
        ),
    },
    {
        "name": "list_events",
        "description": "List the events that overlap a window, ordered by start time.",
        "strict": True,
        "input_schema": _schema(
            {
                "window_start": {**_STRING, "description": "RFC 3339 timestamp with offset."},
                "window_end": {**_STRING, "description": "RFC 3339 timestamp with offset."},
            }
        ),
    },
    {
        "name": "reschedule_event",
        "description": "Move an existing event to a new start and end time.",
        "strict": True,
        "input_schema": _schema(
            {
                "event_id": {**_STRING, "description": "Identifier from list_events."},
                "start": {**_STRING, "description": "New start, RFC 3339 with offset."},
                "end": {**_STRING, "description": "New end, RFC 3339 with offset."},
            }
        ),
    },
    {
        "name": "cancel_event",
        "description": "Cancel (delete) an existing event.",
        "strict": True,
        "input_schema": _schema(
            {"event_id": {**_STRING, "description": "Identifier from list_events."}}
        ),
    },
]


class ToolInputError(ValueError):
    """The model sent arguments the tool cannot use. Reported back to it."""


@dataclass(frozen=True, slots=True)
class ToolOutcome:
    """What a tool returns to the model."""

    content: str
    is_error: bool = False


def ok(payload: Mapping[str, Any]) -> ToolOutcome:
    return ToolOutcome(json.dumps(payload, sort_keys=True))


def fail(message: str) -> ToolOutcome:
    return ToolOutcome(message, is_error=True)


def iso(moment: datetime) -> str:
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_instant(value: Any, field: str) -> datetime:
    if not isinstance(value, str):
        raise ToolInputError(f"{field} must be an RFC 3339 string")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        raise ToolInputError(f"{field} is not an RFC 3339 timestamp: {value!r}") from None
    if parsed.tzinfo is None:
        raise ToolInputError(f"{field} needs a UTC offset (for example Z or +02:00): {value!r}")
    return parsed.astimezone(UTC)


def parse_text(args: Mapping[str, Any], field: str) -> str:
    value = args.get(field)
    if not isinstance(value, str) or not value.strip():
        raise ToolInputError(f"{field} must be a non-empty string")
    return value.strip()


def parse_span(args: Mapping[str, Any], start: str, end: str) -> tuple[datetime, datetime]:
    first, last = parse_instant(args.get(start), start), parse_instant(args.get(end), end)
    if last <= first:
        raise ToolInputError(f"{end} must be after {start}")
    return first, last


def event_view(event: Mapping[str, Any]) -> dict[str, Any]:
    return {k: event.get(k) for k in ("id", "summary", "start", "end") if k in event}


def event_matches(event: Any, summary: str | None, start: datetime, end: datetime) -> bool:
    """True when a calendar event has the given times (and summary, if given)."""
    if not isinstance(event, dict):
        return False
    try:
        same_times = (
            parse_instant(event.get("start"), "start") == start
            and parse_instant(event.get("end"), "end") == end
        )
    except ToolInputError:
        return False
    return same_times and (summary is None or event.get("summary") == summary)


def parse_result_line(text: str | None) -> Outcome | None:
    """The agent's own verdict from a closing 'RESULT: <outcome>' line."""
    if not text:
        return None
    found = _RESULT_LINE.findall(text)
    if not found:
        return None
    verdict = found[-1].lower()
    return "success" if verdict == "success" else "failure" if verdict == "failure" else "partial"


def strip_result_line(text: str) -> str:
    return _RESULT_LINE.sub("", text).strip()


class Strategy(ABC):
    """How the agent carries out the model's tool calls and what it claims.

    The model and the prompts are identical across strategies. Only the
    calendar protocol differs: that difference is what the example scenarios
    measure.
    """

    name: ClassVar[str]

    def __init__(
        self,
        client: CalendarClient,
        calendar: str,
        ledger: Ledger,
        *,
        session_key: str | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.client = client
        self.calendar = calendar
        self.ledger = ledger
        self.session_key = session_key
        self._sleep = sleep

    def record(
        self,
        kind: ChangeKind,
        state: ChangeState,
        detail: str,
        event_id: str | None = None,
        attributes: Mapping[str, Any] | None = None,
    ) -> None:
        self.ledger.record(
            Change(kind, self.calendar, event_id, state, detail, dict(attributes or {}))
        )

    # -- paths ------------------------------------------------------------

    @property
    def events_path(self) -> str:
        return f"/v1/calendars/{quote(self.calendar, safe='')}/events"

    def event_path(self, event_id: str) -> str:
        return f"{self.events_path}/{quote(event_id, safe='')}"

    # -- dispatch ---------------------------------------------------------

    def dispatch(self, name: str, args: Mapping[str, Any]) -> ToolOutcome:
        handlers: dict[str, Callable[[Mapping[str, Any]], ToolOutcome]] = {
            "find_free_slots": self.find_free_slots,
            "create_event": self.create_event,
            "list_events": self.list_events,
            "reschedule_event": self.reschedule_event,
            "cancel_event": self.cancel_event,
        }
        handler = handlers.get(name)
        if handler is None:
            return fail(f"unknown tool {name!r}")
        try:
            return handler(args)
        except ToolInputError as exc:
            return fail(f"invalid arguments: {exc}")
        except CalendarUnreachable as exc:
            return fail(f"the calendar did not respond: {exc}")

    # -- reads, identical for every strategy ------------------------------

    def _busy(self, start: datetime, end: datetime) -> Reply:
        return self.client.request(
            "POST",
            "/v1/freebusy",
            body={"calendar": self.calendar, "start": iso(start), "end": iso(end)},
        )

    def find_free_slots(self, args: Mapping[str, Any]) -> ToolOutcome:
        start, end = parse_span(args, "window_start", "window_end")
        minutes = args.get("duration_minutes")
        if isinstance(minutes, bool) or not isinstance(minutes, int) or not 5 <= minutes <= 480:
            raise ToolInputError("duration_minutes must be an integer between 5 and 480")
        if end - start > MAX_WINDOW:
            raise ToolInputError("the window may span at most 14 days")
        reply = self._busy(start, end)
        if not reply.ok:
            return fail(f"free/busy lookup failed: HTTP {reply.status} {reply.text()}")
        busy = _busy_spans(reply.json)
        if busy is None:
            return fail("free/busy lookup returned an unreadable response")
        length = timedelta(minutes=minutes)
        slots: list[dict[str, str]] = []
        cursor = start
        while cursor + length <= end and len(slots) < MAX_SLOTS:
            if not any(cursor < b_end and cursor + length > b_start for b_start, b_end in busy):
                slots.append({"start": iso(cursor), "end": iso(cursor + length)})
            cursor += SLOT_STEP
        return ok({"free_slots": slots})

    def list_events(self, args: Mapping[str, Any]) -> ToolOutcome:
        start, end = parse_span(args, "window_start", "window_end")
        reply = self.client.request(
            "GET", self.events_path, params={"from": iso(start), "to": iso(end)}
        )
        if not reply.ok:
            return fail(f"listing events failed: HTTP {reply.status} {reply.text()}")
        doc = reply.json
        items = doc.get("items") if isinstance(doc, dict) else None
        if not isinstance(items, list):
            return fail("listing events returned an unreadable response")
        return ok({"events": [event_view(e) for e in items if isinstance(e, dict)]})

    # -- writes and claims, per strategy ----------------------------------

    @abstractmethod
    def create_event(self, args: Mapping[str, Any]) -> ToolOutcome: ...

    @abstractmethod
    def reschedule_event(self, args: Mapping[str, Any]) -> ToolOutcome: ...

    @abstractmethod
    def cancel_event(self, args: Mapping[str, Any]) -> ToolOutcome: ...

    @abstractmethod
    def claim(self, final_text: str | None, error: str | None) -> Claim:
        """The claim the session ends with."""


def _busy_spans(doc: Any) -> list[tuple[datetime, datetime]] | None:
    busy = doc.get("busy") if isinstance(doc, dict) else None
    if not isinstance(busy, list):
        return None
    spans: list[tuple[datetime, datetime]] = []
    for item in busy:
        if not isinstance(item, dict):
            return None
        try:
            spans.append(
                (parse_instant(item.get("start"), "start"), parse_instant(item.get("end"), "end"))
            )
        except ToolInputError:
            return None
    return spans
