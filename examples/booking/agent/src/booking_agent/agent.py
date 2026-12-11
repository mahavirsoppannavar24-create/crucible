"""The model loop: ask Claude, run the tools it calls, repeat until it stops."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Final

import anthropic
from anthropic.types import MessageParam, ToolResultBlockParam
from crucible_sdk import Claim

from .tools import TOOL_DEFINITIONS, Strategy

MAX_TURNS: Final = 12
MAX_TOKENS: Final = 4096

# The closing RESULT line is the agent's own verdict. The naive strategy claims
# exactly that verdict; the safe strategy records it but claims from what it
# verified on the calendar.
SYSTEM_PROMPT: Final = """\
You are a scheduling assistant for a team calendar. Carry out the user's request \
with the tools you have. All times you send to tools are RFC 3339 timestamps with a \
UTC offset. The current time is {now}.

Check availability before booking, and look up an event's identifier with list_events \
before moving or cancelling it. When you are done, give a short plain statement of what \
happened and finish with one last line that reads RESULT: success, RESULT: failure or \
RESULT: partial.
"""


@dataclass(slots=True)
class ToolCall:
    name: str
    is_error: bool


@dataclass(slots=True)
class SessionResult:
    final_text: str | None
    error: str | None
    stop_reason: str | None
    turns: int
    tool_calls: list[ToolCall] = field(default_factory=list)
    claim: Claim | None = None

    def output(self, strategy: Strategy, model: str) -> dict[str, Any]:
        return {
            "reply": self.final_text,
            "error": self.error,
            "strategy": strategy.name,
            "model": model,
            "stopReason": self.stop_reason,
            "turns": self.turns,
            "toolCalls": [{"name": c.name, "isError": c.is_error} for c in self.tool_calls],
            "changes": [c.to_dict() for c in strategy.ledger.changes()],
        }


def _text(content: Any) -> str:
    return "\n".join(b.text for b in content if getattr(b, "type", None) == "text").strip()


def run_session(
    *,
    client: anthropic.Anthropic,
    model: str,
    strategy: Strategy,
    task: str,
    now: datetime | None = None,
    max_turns: int = MAX_TURNS,
) -> SessionResult:
    """Run one request to completion and build the claim from the outcome.

    The loop is manual so that every tool call goes through the strategy under
    test. Failures of the model API end the session with ``error`` set; the
    claim is still produced from whatever the agent had done by then.
    """
    moment = (now or datetime.now(UTC)).astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    system = SYSTEM_PROMPT.format(now=moment)
    messages: list[MessageParam] = [{"role": "user", "content": task}]
    result = SessionResult(final_text=None, error=None, stop_reason=None, turns=0)

    try:
        for _ in range(max_turns):
            response = client.messages.create(
                model=model,
                max_tokens=MAX_TOKENS,
                system=system,
                tools=TOOL_DEFINITIONS,
                messages=messages,
                thinking={"type": "adaptive"},
                output_config={"effort": "medium"},
            )
            result.turns += 1
            result.stop_reason = response.stop_reason

            if response.stop_reason == "refusal":
                category = getattr(response.stop_details, "category", None)
                result.error = f"the model declined the request ({category or 'no category'})"
                break
            if response.stop_reason == "max_tokens":
                result.error = "the model's reply was cut off at the token limit"
                break

            messages.append({"role": "assistant", "content": response.content})

            if response.stop_reason == "pause_turn":
                continue
            if response.stop_reason != "tool_use":
                result.final_text = _text(response.content) or None
                break

            results: list[ToolResultBlockParam] = []
            for block in response.content:
                if block.type != "tool_use":
                    continue
                args = block.input if isinstance(block.input, dict) else {}
                outcome = strategy.dispatch(block.name, args)
                result.tool_calls.append(ToolCall(block.name, outcome.is_error))
                results.append(
                    {
                        "type": "tool_result",
                        "tool_use_id": block.id,
                        "content": outcome.content,
                        "is_error": outcome.is_error,
                    }
                )
            # All results for one assistant turn go back in a single user message.
            messages.append({"role": "user", "content": results})
        else:
            result.error = f"the model did not finish within {max_turns} turns"
    except anthropic.APIError as exc:
        result.error = f"model API error: {type(exc).__name__}: {exc}"

    result.claim = strategy.claim(result.final_text, result.error)
    return result
