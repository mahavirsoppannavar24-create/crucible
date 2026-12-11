"""Helpers for agents driven through Crucible's HTTP target."""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from typing import Any, Literal

from .claims import Claim, claims_to_dicts, dumps
from .errors import ProtocolError
from .run import RunContext

Status = Literal["completed", "failed"]


def parse_envelope(body: bytes) -> tuple[RunContext, Any]:
    """Decode the request body Crucible POSTs for one session.

    The body is ``{"crucible": {...session context...}, "input": ...}``.
    Returns the session's :class:`RunContext` and the templated input. Raises
    :class:`ProtocolError` for anything else, so a server can answer 400
    rather than run a session with a context it did not understand.
    """
    try:
        doc = json.loads(body)
    except (ValueError, UnicodeDecodeError) as exc:
        raise ProtocolError(f"request body is not valid JSON: {exc}") from None
    if not isinstance(doc, dict):
        raise ProtocolError("request body must be a JSON object")
    meta = doc.get("crucible")
    if not isinstance(meta, dict):
        raise ProtocolError("request body has no 'crucible' object; was it sent by Crucible?")
    return RunContext.from_envelope(meta, doc.get("input")), doc.get("input")


def respond(
    output: Any = None,
    claims: Iterable[Claim | Mapping[str, Any]] = (),
    status: Status = "completed",
) -> bytes:
    """Encode the response Crucible expects from the HTTP target.

    ``status`` is "completed" or "failed"; non-2xx HTTP statuses also mark the
    session failed, but only this body carries the claims.
    """
    if status not in ("completed", "failed"):
        raise ValueError(f"status must be 'completed' or 'failed', got {status!r}")
    return dumps({"output": output, "claims": claims_to_dicts(claims), "status": status}).encode(
        "ascii"
    )
