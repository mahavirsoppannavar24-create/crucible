"""Run context and claim reporting for agents verified with Crucible.

Outside Crucible (``CRUCIBLE_PROTOCOL`` unset) everything here is inert:
``claim`` records nothing and returns False, ``context().is_active`` is False.
"""

from .claims import Claim, Effect, claim
from .errors import CrucibleError, ProtocolError
from .http import parse_envelope, respond
from .run import RunContext, context, output, read_input

__version__ = "0.1.0"

__all__ = [
    "Claim",
    "CrucibleError",
    "Effect",
    "ProtocolError",
    "RunContext",
    "claim",
    "context",
    "output",
    "parse_envelope",
    "read_input",
    "respond",
]
