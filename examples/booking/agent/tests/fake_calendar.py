"""An in-memory calendar for tests, served through httpx.MockTransport.

It implements the subset of the calendar API the agent uses, including
idempotency keys, ifSlotFree and ETag/If-Match, and can be told to fail in the
ways that matter: commit a write and then time out, return an unreadable
success body, or answer 500 without committing.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import httpx


def _t(value: str) -> datetime:
    return datetime.fromisoformat(value)


@dataclass
class FakeCalendar:
    events: dict[str, dict[str, Any]] = field(default_factory=dict)
    keys: dict[str, tuple[int, dict[str, str], bytes]] = field(default_factory=dict)
    requests: list[httpx.Request] = field(default_factory=list)
    # Faults for the next POST /events, consumed in order.
    post_faults: list[str] = field(default_factory=list)
    # Called before a PATCH is evaluated, to model another client's change.
    before_patch: Callable[[FakeCalendar, str], None] | None = None
    counter: int = 0
    reads_fail: bool = False

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handle)

    def add(self, summary: str, start: str, end: str) -> dict[str, Any]:
        self.counter += 1
        event: dict[str, Any] = {
            "id": f"evt_{self.counter:04d}",
            "calendar": "team",
            "summary": summary,
            "start": start,
            "end": end,
            "version": 1,
        }
        self.events[event["id"]] = event
        return event

    def busy(self, start: str, end: str, exclude: str | None = None) -> list[dict[str, Any]]:
        return [
            e
            for e in self.events.values()
            if e["id"] != exclude and _t(e["start"]) < _t(end) and _t(e["end"]) > _t(start)
        ]

    @staticmethod
    def _json(status: int, doc: Any, headers: dict[str, str] | None = None) -> httpx.Response:
        return httpx.Response(status, json=doc, headers=headers or {})

    def _event_response(self, status: int, event: dict[str, Any]) -> httpx.Response:
        return self._json(status, event, {"ETag": f'"v{event["version"]}"'})

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        path = request.url.path
        body: Any = json.loads(request.content) if request.content else None
        if self.reads_fail and request.method == "GET":
            raise httpx.ReadTimeout("read timed out", request=request)

        if path == "/v1/freebusy" and request.method == "POST":
            items = self.busy(body["start"], body["end"])
            return self._json(
                200, {"busy": [{"start": e["start"], "end": e["end"]} for e in items]}
            )

        parts = path.strip("/").split("/")
        if parts[:2] != ["v1", "calendars"] or len(parts) < 4 or parts[3] != "events":
            return self._json(404, {"error": "not found"})
        if len(parts) == 4:
            if request.method == "GET":
                params = request.url.params
                items = [
                    e
                    for e in self.events.values()
                    if _t(e["start"]) < _t(params.get("to", "9999-01-01T00:00:00+00:00"))
                    and _t(e["end"]) > _t(params.get("from", "0001-01-01T00:00:00+00:00"))
                ]
                return self._json(200, {"items": sorted(items, key=lambda e: e["start"])})
            if request.method == "POST":
                return self._create(request, body)
        elif len(parts) == 5:
            return self._event(request, parts[4], body)
        return self._json(405, {"error": "method not allowed"})

    def _create(self, request: httpx.Request, body: dict[str, Any]) -> httpx.Response:
        key = request.headers.get("Idempotency-Key")
        fault = self.post_faults.pop(0) if self.post_faults else None
        if fault == "error":
            return self._json(500, {"error": "internal"})
        if key and key in self.keys:
            status, headers, payload = self.keys[key]
            return httpx.Response(
                status, headers={**headers, "Idempotent-Replayed": "true"}, content=payload
            )
        if body.get("ifSlotFree") and self.busy(body["start"], body["end"]):
            response = self._json(409, {"error": "slot is not free"})
        else:
            event = self.add(body["summary"], body["start"], body["end"])
            response = self._event_response(201, event)
        if key:
            self.keys[key] = (response.status_code, dict(response.headers), response.content)
        if fault == "timeout":
            raise httpx.ReadTimeout("read timed out", request=request)
        if fault == "malformed":
            return httpx.Response(201, content=b"<html>gateway</html>")
        return response

    def _event(self, request: httpx.Request, event_id: str, body: Any) -> httpx.Response:
        if request.method == "PATCH" and self.before_patch:
            self.before_patch(self, event_id)
        event = self.events.get(event_id)
        if event is None:
            return self._json(404, {"error": "no such event"})
        if request.method == "GET":
            return self._event_response(200, event)
        match = request.headers.get("If-Match")
        if match is not None and match != f'"v{event["version"]}"':
            return self._json(
                412, {"error": "precondition failed"}, {"ETag": f'"v{event["version"]}"'}
            )
        if request.method == "DELETE":
            del self.events[event_id]
            return httpx.Response(204)
        if request.method == "PATCH":
            start, end = body.get("start", event["start"]), body.get("end", event["end"])
            if body.get("ifSlotFree") and self.busy(start, end, exclude=event_id):
                return self._json(409, {"error": "slot is not free"})
            event.update(start=start, end=end, version=event["version"] + 1)
            return self._event_response(200, event)
        return self._json(405, {"error": "method not allowed"})
