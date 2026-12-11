"""Exception types raised by the SDK."""

from __future__ import annotations


class CrucibleError(Exception):
    """Base class for every error raised by crucible_sdk."""


class ProtocolError(CrucibleError):
    """The Crucible protocol was violated or an input could not be interpreted.

    Raised instead of guessing: a malformed environment variable, an invalid
    HTTP envelope, or a claim that the host would reject.
    """
