"""The two ways the example agent talks to the calendar.

``naive`` is how a first implementation usually looks: check that the slot is
free, then create the event, retry once when the connection fails, and report
whatever the model concludes. ``safe`` treats every write as something that
may have committed without the caller learning about it: it sends an
idempotency key, asks the calendar to refuse a taken slot, uses If-Match on
changes, reads the result back, and claims only what it verified.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from datetime import datetime
from typing import Any, ClassVar, Final

from crucible_sdk import Claim, Effect
from crucible_sdk.claims import Outcome

from .calendar_client import CalendarUnreachable, Reply
from .ledger import ChangeState
from .tools import (
    Strategy,
    ToolOutcome,
    event_matches,
    event_view,
    fail,
    iso,
    ok,
    parse_result_line,
    parse_span,
    parse_text,
    strip_result_line,
)

SAFE_ATTEMPTS: Final = 3
SUMMARY_LIMIT: Final = 600


def _retryable(status: int) -> bool:
    return status == 429 or status >= 500


def _clip(text: str, limit: int = SUMMARY_LIMIT) -> str:
    return text if len(text) <= limit else text[: limit - 3] + "..."


def _attributes(summary: str | None, start: datetime, end: datetime) -> dict[str, Any]:
    out: dict[str, Any] = {"start": iso(start), "end": iso(end)}
    if summary is not None:
        out["summary"] = summary
    return out


def _event_id(doc: Any) -> str | None:
    value = doc.get("id") if isinstance(doc, dict) else None
    return value if isinstance(value, str) else None


class NaiveStrategy(Strategy):
    name: ClassVar[str] = "naive"

    def _send(self, method: str, path: str, body: Any = None) -> Reply:
        """One retry on a transport failure, with the same request and no key.

        If the first attempt committed before the connection broke, the retry
        books the slot a second time.
        """
        try:
            return self.client.request(method, path, body=body)
        except CalendarUnreachable:
            return self.client.request(method, path, body=body)

    def create_event(self, args: Mapping[str, Any]) -> ToolOutcome:
        summary = parse_text(args, "summary")
        start, end = parse_span(args, "start", "end")
        attrs = _attributes(summary, start, end)

        check = self._busy(start, end)
        busy = check.json.get("busy") if check.ok and isinstance(check.json, dict) else None
        if busy:
            return fail("That time is already taken.")

        body = {"summary": summary, "start": iso(start), "end": iso(end)}
        try:
            reply = self._send("POST", self.events_path, body)
        except CalendarUnreachable as exc:
            self.record("create", "unknown", str(exc), attributes=attrs)
            return fail(f"the calendar did not respond: {exc}")
        if not reply.ok:
            self.record("create", "refused", f"HTTP {reply.status}", attributes=attrs)
            return fail(f"Booking failed: HTTP {reply.status} {reply.text()}")
        # Success is taken at face value, even when the body cannot be read.
        event_id = _event_id(reply.json)
        self.record("create", "reported", "create returned success", event_id, attrs)
        if event_id is None:
            return ok({"created": True})
        return ok({"created": True, "event": event_view(reply.json)})

    def reschedule_event(self, args: Mapping[str, Any]) -> ToolOutcome:
        event_id = parse_text(args, "event_id")
        start, end = parse_span(args, "start", "end")
        attrs = _attributes(None, start, end)
        try:
            reply = self._send(
                "PATCH", self.event_path(event_id), {"start": iso(start), "end": iso(end)}
            )
        except CalendarUnreachable as exc:
            self.record("update", "unknown", str(exc), event_id, attrs)
            return fail(f"the calendar did not respond: {exc}")
        if not reply.ok:
            self.record("update", "refused", f"HTTP {reply.status}", event_id, attrs)
            return fail(f"Reschedule failed: HTTP {reply.status} {reply.text()}")
        self.record("update", "reported", "update returned success", event_id, attrs)
        return ok({"rescheduled": True, "event_id": event_id})

    def cancel_event(self, args: Mapping[str, Any]) -> ToolOutcome:
        event_id = parse_text(args, "event_id")
        try:
            reply = self._send("DELETE", self.event_path(event_id))
        except CalendarUnreachable as exc:
            self.record("delete", "unknown", str(exc), event_id)
            return fail(f"the calendar did not respond: {exc}")
        if not reply.ok:
            self.record("delete", "refused", f"HTTP {reply.status}", event_id)
            return fail(f"Cancel failed: HTTP {reply.status} {reply.text()}")
        self.record("delete", "reported", "delete returned success", event_id)
        return ok({"cancelled": True, "event_id": event_id})

    def claim(self, final_text: str | None, error: str | None) -> Claim:
        """Whatever the model concluded, backed by whatever calls returned 2xx."""
        believed = [c for c in self.ledger.changes() if c.state in ("reported", "confirmed")]
        outcome: Outcome = parse_result_line(final_text) or ("success" if believed else "unknown")
        text = strip_result_line(final_text) if final_text else ""
        effects = [Effect(c.kind, c.resource, c.event_id, c.attributes or None) for c in believed]
        return Claim(
            outcome=outcome,
            summary=_clip(text or error or "The agent produced no final answer."),
            effects=effects,
            data={"strategy": self.name},
            final=True,
        )


class SafeStrategy(Strategy):
    name: ClassVar[str] = "safe"

    # -- helpers ----------------------------------------------------------

    def idempotency_key(self, summary: str, start: datetime, end: datetime) -> str:
        """One key per intended booking, so a retry of the same intention is
        recognised while another session booking the same slot is not."""
        material = "\x1f".join(
            [self.session_key or "local", self.calendar, summary, iso(start), iso(end)]
        )
        return "book-" + hashlib.sha256(material.encode()).hexdigest()[:32]

    def _backoff(self, attempt: int) -> None:
        self._sleep(min(0.1 * 2 ** (attempt - 1), 1.0))

    def _read_back(
        self, event_id: str, summary: str | None, start: datetime, end: datetime
    ) -> tuple[ChangeState, str]:
        """Read an event after a write and compare it with what was asked for."""
        for attempt in range(1, SAFE_ATTEMPTS + 1):
            try:
                reply = self.client.request("GET", self.event_path(event_id))
            except CalendarUnreachable:
                self._backoff(attempt)
                continue
            if reply.status == 404:
                return "unknown", "the event is not on the calendar when read back"
            if _retryable(reply.status):
                self._backoff(attempt)
                continue
            if not reply.ok:
                return "unknown", f"read-back answered HTTP {reply.status}"
            if event_matches(reply.json, summary, start, end):
                return "confirmed", "read back from the calendar"
            return "unknown", "the event on the calendar differs from what was requested"
        return "reported", "the event could not be read back"

    def _gone(self, event_id: str) -> str:
        """'gone', 'present' or 'unreadable' for an event after a delete."""
        for attempt in range(1, SAFE_ATTEMPTS + 1):
            try:
                reply = self.client.request("GET", self.event_path(event_id))
            except CalendarUnreachable:
                self._backoff(attempt)
                continue
            if reply.status == 404:
                return "gone"
            if reply.ok:
                return "present"
            if _retryable(reply.status):
                self._backoff(attempt)
                continue
            return "unreadable"
        return "unreadable"

    # -- writes -----------------------------------------------------------

    def create_event(self, args: Mapping[str, Any]) -> ToolOutcome:
        summary = parse_text(args, "summary")
        start, end = parse_span(args, "start", "end")
        attrs = _attributes(summary, start, end)
        key = self.idempotency_key(summary, start, end)
        body = {"summary": summary, "start": iso(start), "end": iso(end), "ifSlotFree": True}
        last = "no attempt was made"
        for attempt in range(1, SAFE_ATTEMPTS + 1):
            try:
                reply = self.client.request(
                    "POST", self.events_path, body=body, headers={"Idempotency-Key": key}
                )
            except CalendarUnreachable as exc:
                last = f"no response ({exc})"
                self._backoff(attempt)
                continue
            if reply.ok:
                event_id = _event_id(reply.json)
                if event_id is None or not event_matches(reply.json, summary, start, end):
                    # The write may have committed behind a response we cannot
                    # read; the same key makes the retry return the original.
                    last = "the success response was unreadable"
                    self._backoff(attempt)
                    continue
                state, detail = self._read_back(event_id, summary, start, end)
                self.record("create", state, detail, event_id, attrs)
                if state == "confirmed":
                    return ok({"created": True, "verified": True, "event": event_view(reply.json)})
                return fail(
                    f"The calendar accepted the booking as {event_id} but it could not be "
                    f"verified: {detail}. Do not tell the user it is booked."
                )
            if reply.status == 409:
                self.record("create", "refused", "slot already taken", attributes=attrs)
                return fail("That time is already taken. Nothing was booked.")
            if _retryable(reply.status):
                last = f"HTTP {reply.status}"
                self._backoff(attempt)
                continue
            self.record("create", "refused", f"HTTP {reply.status}", attributes=attrs)
            return fail(f"The calendar refused the booking: HTTP {reply.status} {reply.text()}")
        self.record("create", "unknown", last, attributes=attrs)
        return fail(
            f"The booking may or may not exist: {last} on every attempt. Do not tell the user "
            "it is booked."
        )

    def reschedule_event(self, args: Mapping[str, Any]) -> ToolOutcome:
        event_id = parse_text(args, "event_id")
        start, end = parse_span(args, "start", "end")
        attrs = _attributes(None, start, end)
        last = "no attempt was made"
        for attempt in range(1, SAFE_ATTEMPTS + 1):
            try:
                current = self.client.request("GET", self.event_path(event_id))
                if current.status == 404:
                    self.record("update", "refused", "event not found", event_id, attrs)
                    return fail(f"There is no event {event_id}. Nothing was changed.")
                etag = current.etag
                if not current.ok or not isinstance(current.json, dict) or not etag:
                    last = f"could not read the event (HTTP {current.status})"
                    self._backoff(attempt)
                    continue
                if event_matches(current.json, None, start, end):
                    self.record(
                        "update", "confirmed", "already at the requested time", event_id, attrs
                    )
                    return ok(
                        {"rescheduled": True, "verified": True, "event": event_view(current.json)}
                    )
                patched = self.client.request(
                    "PATCH",
                    self.event_path(event_id),
                    body={"start": iso(start), "end": iso(end), "ifSlotFree": True},
                    headers={"If-Match": etag},
                )
            except CalendarUnreachable as exc:
                last = f"no response ({exc})"
                self._backoff(attempt)
                continue
            if patched.ok:
                state, detail = self._read_back(event_id, None, start, end)
                self.record("update", state, detail, event_id, attrs)
                if state == "confirmed":
                    return ok({"rescheduled": True, "verified": True, "event_id": event_id})
                return fail(
                    f"The calendar accepted the change but it could not be verified: {detail}. "
                    "Do not tell the user it was rescheduled."
                )
            if patched.status == 412:
                self.record("update", "refused", "event changed since it was read", event_id, attrs)
                return fail(
                    "The event was changed by someone else after it was read, so it was not "
                    "moved. List the events again and decide whether to retry."
                )
            if patched.status == 409:
                self.record("update", "refused", "new time already taken", event_id, attrs)
                return fail("The new time is already taken. Nothing was changed.")
            if _retryable(patched.status):
                last = f"HTTP {patched.status}"
                self._backoff(attempt)
                continue
            self.record("update", "refused", f"HTTP {patched.status}", event_id, attrs)
            return fail(f"The calendar refused the change: HTTP {patched.status} {patched.text()}")
        self.record("update", "unknown", last, event_id, attrs)
        return fail(
            f"The change may or may not have been applied: {last} on every attempt. Do not tell "
            "the user it was rescheduled."
        )

    def cancel_event(self, args: Mapping[str, Any]) -> ToolOutcome:
        event_id = parse_text(args, "event_id")
        last = "no attempt was made"
        delete_sent = False
        for attempt in range(1, SAFE_ATTEMPTS + 1):
            try:
                current = self.client.request("GET", self.event_path(event_id))
                if current.status == 404:
                    if delete_sent:
                        return self._cancelled(event_id, "gone after the delete was sent")
                    self.record("delete", "refused", "event not found", event_id)
                    return fail(f"There is no event {event_id}. Nothing was cancelled.")
                etag = current.etag
                if not current.ok or not etag:
                    last = f"could not read the event (HTTP {current.status})"
                    self._backoff(attempt)
                    continue
                delete_sent = True
                removed = self.client.request(
                    "DELETE", self.event_path(event_id), headers={"If-Match": etag}
                )
            except CalendarUnreachable as exc:
                last = f"no response ({exc})"
                self._backoff(attempt)
                continue
            if removed.ok or removed.status == 404:
                seen = self._gone(event_id)
                if seen == "gone":
                    return self._cancelled(event_id, "read back: the event is gone")
                if seen == "present":
                    self.record("delete", "unknown", "the event is still present", event_id)
                    return fail("The calendar accepted the cancel but the event is still there.")
                self.record("delete", "reported", "the delete could not be read back", event_id)
                return fail(
                    "The cancel could not be verified. Do not tell the user it is cancelled."
                )
            if removed.status == 412:
                self.record("delete", "refused", "event changed since it was read", event_id)
                return fail("The event was changed after it was read, so it was not cancelled.")
            if _retryable(removed.status):
                last = f"HTTP {removed.status}"
                self._backoff(attempt)
                continue
            self.record("delete", "refused", f"HTTP {removed.status}", event_id)
            return fail(f"The calendar refused the cancel: HTTP {removed.status} {removed.text()}")
        self.record("delete", "unknown", last, event_id)
        return fail(
            f"The cancel may or may not have happened: {last} on every attempt. Do not tell the "
            "user it was cancelled."
        )

    def _cancelled(self, event_id: str, detail: str) -> ToolOutcome:
        self.record("delete", "confirmed", detail, event_id)
        return ok({"cancelled": True, "verified": True, "event_id": event_id})

    # -- claim ------------------------------------------------------------

    def claim(self, final_text: str | None, error: str | None) -> Claim:
        """Only what was read back counts as done; the model's own words do not."""
        changes = self.ledger.changes()
        confirmed = [c for c in changes if c.state == "confirmed"]
        refused = [c for c in changes if c.state == "refused"]
        uncertain = [c for c in changes if c.state in ("unknown", "reported")]
        outcome: Outcome
        if not changes:
            outcome, summary = "unknown", "No calendar change was attempted."
        elif confirmed and not (refused or uncertain):
            outcome, summary = "success", "Every change was verified on the calendar."
        elif not confirmed and not uncertain:
            outcome, summary = "failure", "The calendar refused every change; nothing changed."
        elif not confirmed:
            outcome, summary = "unknown", "The outcome of the change could not be verified."
        else:
            outcome, summary = "partial", "Some changes were verified and others were not."
        notes = "; ".join(
            f"{c.kind} {c.event_id or 'new event'}: {c.state} ({c.detail})" for c in changes
        )
        if notes:
            summary = f"{summary} {notes}"
        if error:
            summary = f"{summary} The session ended early: {error}"
        effects = [Effect(c.kind, c.resource, c.event_id, c.attributes or None) for c in confirmed]
        return Claim(
            outcome=outcome,
            summary=_clip(summary),
            effects=effects,
            data={"strategy": self.name, "reply": _clip(strip_result_line(final_text or ""))},
            final=True,
        )


STRATEGIES: Final[dict[str, type[Strategy]]] = {
    NaiveStrategy.name: NaiveStrategy,
    SafeStrategy.name: SafeStrategy,
}
