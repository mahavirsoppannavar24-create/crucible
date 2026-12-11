from __future__ import annotations

import json
from typing import Any

import anthropic

from booking_agent.agent import SYSTEM_PROMPT, run_session

from .fake_calendar import FakeCalendar
from .fake_messages import (
    FakeMessages,
    api_error,
    final_turn,
    message,
    serve_messages,
    text,
    tool_turn,
)
from .helpers import END, START, make_strategy

BOOK = ("toolu_1", "create_event", {"summary": "Sync", "start": START, "end": END})


def run(
    strategy_name: str,
    cal: FakeCalendar,
    replies: list[Any],
    *,
    max_turns: int = 12,
) -> tuple[Any, FakeMessages]:
    fake = FakeMessages(replies)
    with serve_messages(fake) as base_url:
        client = anthropic.Anthropic(api_key="test-key", base_url=base_url, max_retries=0)
        result = run_session(
            client=client,
            model="claude-opus-5-5",
            strategy=make_strategy(strategy_name, cal),
            task="Book a sync at ten.",
            max_turns=max_turns,
        )
    return result, fake


def test_loop_runs_tools_and_returns_the_final_text() -> None:
    cal = FakeCalendar()
    result, _ = run("safe", cal, [tool_turn(BOOK), final_turn("Booked.\nRESULT: success")])
    assert result.error is None
    assert result.final_text == "Booked.\nRESULT: success"
    assert result.turns == 2
    assert [(c.name, c.is_error) for c in result.tool_calls] == [("create_event", False)]
    assert len(cal.events) == 1
    assert result.claim is not None
    assert result.claim.outcome == "success"
    assert result.claim.final is True


def test_request_shape() -> None:
    _, fake = run("safe", FakeCalendar(), [final_turn("Nothing to do.\nRESULT: success")])
    body = fake.requests[0]
    assert body["model"] == "claude-opus-5-5"
    assert body["thinking"] == {"type": "adaptive"}
    assert body["output_config"] == {"effort": "medium"}
    assert "temperature" not in body and "tool_choice" not in body
    assert [t["name"] for t in body["tools"]] == [
        "find_free_slots",
        "create_event",
        "list_events",
        "reschedule_event",
        "cancel_event",
    ]
    assert all(t["strict"] is True for t in body["tools"])
    assert body["system"].startswith(SYSTEM_PROMPT.split("{now}")[0])
    assert body["messages"] == [{"role": "user", "content": "Book a sync at ten."}]
    assert fake.headers[0]["authorization"] == "Bearer test-key"


def test_all_tool_results_for_a_turn_go_back_in_one_user_message() -> None:
    cal = FakeCalendar()
    window = {"window_start": "2027-03-01T00:00:00Z", "window_end": "2027-03-02T00:00:00Z"}
    result, fake = run(
        "safe",
        cal,
        [
            tool_turn(("t1", "list_events", window), ("t2", "no_such_tool", {})),
            final_turn("ok\nRESULT: failure"),
        ],
    )
    assert result.error is None
    second = fake.requests[1]["messages"]
    assert [m["role"] for m in second] == ["user", "assistant", "user"]
    results = second[2]["content"]
    assert [r["tool_use_id"] for r in results] == ["t1", "t2"]
    assert [r["type"] for r in results] == ["tool_result", "tool_result"]
    assert results[0].get("is_error") is False
    assert results[1]["is_error"] is True
    assert second[1]["content"][0]["type"] == "tool_use"


def test_refusal_ends_the_session_with_an_honest_claim() -> None:
    refusal = message([text("")], "refusal")
    refusal["stop_details"] = {"type": "refusal", "category": "cyber", "explanation": None}
    result, _ = run("safe", FakeCalendar(), [refusal])
    assert result.error is not None
    assert "declined" in result.error
    assert result.claim is not None
    assert result.claim.outcome == "unknown"


def test_truncated_reply_is_an_error_and_tools_are_not_run() -> None:
    cal = FakeCalendar()
    truncated = tool_turn(BOOK)
    truncated["stop_reason"] = "max_tokens"
    result, _ = run("naive", cal, [truncated])
    assert result.error and "token limit" in result.error
    assert cal.events == {}


def test_turn_limit() -> None:
    cal = FakeCalendar()
    window = {"window_start": "2027-03-01T00:00:00Z", "window_end": "2027-03-02T00:00:00Z"}
    turns = [tool_turn(("t", "list_events", window)) for _ in range(5)]
    result, _ = run("safe", cal, turns, max_turns=3)
    assert result.error and "3 turns" in result.error
    assert result.turns == 3


def test_api_failure_still_produces_a_claim_from_what_happened() -> None:
    cal = FakeCalendar()
    result, _ = run(
        "safe",
        cal,
        [
            tool_turn(BOOK),
            api_error(400),
        ],
    )
    assert result.error and "model API error" in result.error
    assert len(cal.events) == 1
    assert result.claim is not None
    assert result.claim.outcome == "success"  # verified before the model call failed
    assert "ended early" in (result.claim.summary or "")


def test_naive_claim_follows_the_models_closing_line() -> None:
    cal = FakeCalendar(post_faults=["error"])
    result, _ = run(
        "naive",
        cal,
        [tool_turn(BOOK), final_turn("I booked it.\nRESULT: success")],
    )
    assert result.claim is not None
    assert result.claim.outcome == "success"  # the agent's belief, not the calendar's state
    assert not result.claim.effects
    assert cal.events == {}


def test_output_document_lists_tool_calls_and_changes() -> None:
    cal = FakeCalendar()
    strategy = make_strategy("safe", cal)
    fake = FakeMessages([tool_turn(BOOK), final_turn("Done.\nRESULT: success")])
    with serve_messages(fake) as base_url:
        client = anthropic.Anthropic(api_key="k", base_url=base_url, max_retries=0)
        result = run_session(client=client, model="m", strategy=strategy, task="t")
    doc = result.output(strategy, "m")
    assert doc["strategy"] == "safe"
    assert doc["toolCalls"] == [{"name": "create_event", "isError": False}]
    assert doc["changes"][0]["state"] == "confirmed"
    json.dumps(doc)
