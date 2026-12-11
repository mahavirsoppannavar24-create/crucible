"""A small HTTP client for the calendar service the agent books against."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import httpx


class CalendarUnreachable(Exception):
    """The request may or may not have reached the calendar.

    Raised for timeouts, resets and other transport failures. The caller
    cannot tell whether the write committed, which is exactly the situation
    idempotency keys exist for.
    """


@dataclass(frozen=True, slots=True)
class Reply:
    status: int
    headers: Mapping[str, str]
    body: bytes

    @property
    def ok(self) -> bool:
        return 200 <= self.status < 300

    @property
    def json(self) -> Any:
        """The decoded body, or None when it is empty or not JSON."""
        if not self.body:
            return None
        try:
            return json.loads(self.body)
        except ValueError:
            return None

    @property
    def etag(self) -> str | None:
        return self.headers.get("etag")

    def text(self, limit: int = 400) -> str:
        decoded = self.body.decode("utf-8", errors="replace")
        return decoded if len(decoded) <= limit else decoded[:limit] + "..."


class CalendarClient:
    """Thin wrapper over :class:`httpx.Client` bound to one calendar service."""

    def __init__(
        self,
        base_url: str,
        *,
        timeout: float = 10.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self._http = httpx.Client(
            base_url=base_url.rstrip("/"),
            timeout=timeout,
            transport=transport,
            follow_redirects=False,
        )

    def request(
        self,
        method: str,
        path: str,
        *,
        body: Any = None,
        headers: Mapping[str, str] | None = None,
        params: Mapping[str, str] | None = None,
    ) -> Reply:
        try:
            resp = self._http.request(
                method, path, json=body, headers=dict(headers or {}), params=params
            )
        except httpx.TransportError as exc:
            raise CalendarUnreachable(f"{method} {path}: {type(exc).__name__}: {exc}") from exc
        return Reply(
            status=resp.status_code,
            headers={k.lower(): v for k, v in resp.headers.items()},
            body=resp.content,
        )

    def close(self) -> None:
        self._http.close()
