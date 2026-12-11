"""The agent's own record of the calendar changes it attempted.

The ledger is what the final claim is built from. Each entry says what the
agent tried to change and how well it knows the outcome, so a claim can be
no stronger than the evidence behind it.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Any, Literal

ChangeKind = Literal["create", "update", "delete"]

# confirmed: read back from the calendar after the write.
# reported: the write call returned success but nothing was read back.
# refused: the calendar rejected the change; nothing was written.
# unknown: the outcome could not be determined.
ChangeState = Literal["confirmed", "reported", "refused", "unknown"]


@dataclass(slots=True)
class Change:
    kind: ChangeKind
    calendar: str
    event_id: str | None
    state: ChangeState
    detail: str
    attributes: dict[str, Any] = field(default_factory=dict)

    @property
    def resource(self) -> str:
        return f"calendars/{self.calendar}/events"

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "resource": self.resource,
            "id": self.event_id,
            "state": self.state,
            "detail": self.detail,
            "attributes": self.attributes,
        }


class Ledger:
    """Thread-safe list of changes (tools may run concurrently in future)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._changes: list[Change] = []

    def record(self, change: Change) -> None:
        with self._lock:
            self._changes.append(change)

    def changes(self) -> list[Change]:
        with self._lock:
            return list(self._changes)
