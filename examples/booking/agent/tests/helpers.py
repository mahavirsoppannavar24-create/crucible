from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import httpx

from booking_agent.calendar_client import CalendarClient
from booking_agent.ledger import Ledger
from booking_agent.strategies import STRATEGIES
from booking_agent.tools import Strategy

from .fake_calendar import FakeCalendar

START = "2027-03-01T10:00:00Z"
END = "2027-03-01T10:30:00Z"


def make_strategy(
    name: str,
    calendar: FakeCalendar | httpx.BaseTransport,
    *,
    session_key: str | None = "booker#1",
) -> Strategy:
    transport = calendar.transport() if isinstance(calendar, FakeCalendar) else calendar
    client = CalendarClient("http://calendar.test", timeout=1.0, transport=transport)
    return STRATEGIES[name](
        client, "team", Ledger(), session_key=session_key, sleep=lambda _seconds: None
    )


def create_args(summary: str = "Sync", start: str = START, end: str = END) -> Mapping[str, Any]:
    return {"summary": summary, "start": start, "end": end}
