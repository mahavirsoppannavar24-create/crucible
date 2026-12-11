from __future__ import annotations

import json

import httpx
import pytest

from booking_agent.tools import ToolInputError, parse_instant, parse_result_line

from .fake_calendar import FakeCalendar
from .helpers import END, START, create_args, make_strategy

# -- shared reads -----------------------------------------------------------


def test_find_free_slots_skips_busy_time_and_respects_duration() -> None:
    cal = FakeCalendar()
    cal.add("Standup", "2027-03-01T09:00:00Z", "2027-03-01T10:00:00Z")
    out = make_strategy("safe", cal).dispatch(
        "find_free_slots",
        {
            "window_start": "2027-03-01T09:00:00Z",
            "window_end": "2027-03-01T11:30:00Z",
            "duration_minutes": 60,
        },
    )
    assert not out.is_error
    slots = json.loads(out.content)["free_slots"]
    assert [s["start"] for s in slots] == [
        "2027-03-01T10:00:00Z",
        "2027-03-01T10:30:00Z",
    ]
    assert slots[0]["end"] == "2027-03-01T11:00:00Z"


@pytest.mark.parametrize(
    "args",
    [
        {"window_start": "2027-03-01T09:00:00Z", "window_end": "2027-03-01T10:00:00Z"},
        {
            "window_start": "2027-03-01T09:00:00Z",
            "window_end": "2027-03-01T10:00:00Z",
            "duration_minutes": 1,
        },
        {
            "window_start": "2027-03-01T09:00:00",
            "window_end": "2027-03-01T10:00:00Z",
            "duration_minutes": 30,
        },
        {
            "window_start": "2027-03-01T10:00:00Z",
            "window_end": "2027-03-01T09:00:00Z",
            "duration_minutes": 30,
        },
        {
            "window_start": "2027-03-01T00:00:00Z",
            "window_end": "2027-04-01T00:00:00Z",
            "duration_minutes": 30,
        },
    ],
)
def test_invalid_tool_arguments_come_back_as_errors_not_exceptions(args: dict[str, object]) -> None:
    out = make_strategy("naive", FakeCalendar()).dispatch("find_free_slots", args)
    assert out.is_error
    assert out.content.startswith("invalid arguments")


def test_unknown_tool_is_an_error_result() -> None:
    out = make_strategy("safe", FakeCalendar()).dispatch("delete_everything", {})
    assert out.is_error


def test_list_events_returns_overlapping_events_only() -> None:
    cal = FakeCalendar()
    cal.add("In", START, END)
    cal.add("Out", "2027-03-02T10:00:00Z", "2027-03-02T10:30:00Z")
    out = make_strategy("safe", cal).dispatch(
        "list_events",
        {"window_start": "2027-03-01T00:00:00Z", "window_end": "2027-03-02T00:00:00Z"},
    )
    assert [e["summary"] for e in json.loads(out.content)["events"]] == ["In"]


def test_calendar_down_is_reported_to_the_model() -> None:
    def refuse(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    out = make_strategy("safe", httpx.MockTransport(refuse)).dispatch(
        "list_events",
        {"window_start": "2027-03-01T00:00:00Z", "window_end": "2027-03-02T00:00:00Z"},
    )
    assert out.is_error
    assert "did not respond" in out.content


def test_parse_helpers() -> None:
    assert (
        parse_instant("2027-03-01T12:00:00+02:00", "t").isoformat() == "2027-03-01T10:00:00+00:00"
    )
    with pytest.raises(ToolInputError):
        parse_instant(5, "t")
    assert parse_result_line("done\nRESULT: Success\n") == "success"
    assert parse_result_line("RESULT: failure\nRESULT: partial") == "partial"
    assert parse_result_line("all good") is None


# -- naive ---------------------------------------------------------------


def test_naive_create_books_and_claims_the_effect() -> None:
    cal = FakeCalendar()
    s = make_strategy("naive", cal)
    out = s.dispatch("create_event", create_args())
    assert not out.is_error
    assert len(cal.events) == 1
    claim = s.claim("Booked.\nRESULT: success", None)
    assert claim.outcome == "success"
    assert [(e.kind, e.resource) for e in claim.effects] == [("create", "calendars/team/events")]
    assert "Idempotency-Key" not in cal.requests[-1].headers
    assert "ifSlotFree" not in json.loads(cal.requests[-1].content)


def test_naive_double_books_when_a_timeout_hides_a_committed_write() -> None:
    cal = FakeCalendar(post_faults=["timeout"])
    s = make_strategy("naive", cal)
    out = s.dispatch("create_event", create_args())
    assert not out.is_error
    # The first attempt committed, the retry had no key and created a second event.
    assert len(cal.events) == 2
    assert s.claim("RESULT: success", None).outcome == "success"


def test_naive_claims_success_for_an_unreadable_success_body() -> None:
    cal = FakeCalendar(post_faults=["malformed"])
    s = make_strategy("naive", cal)
    out = s.dispatch("create_event", create_args())
    assert not out.is_error
    claim = s.claim("Booked.\nRESULT: success", None)
    assert claim.outcome == "success"
    assert claim.effects[0].id is None


def test_naive_check_then_create_refuses_a_visibly_busy_slot() -> None:
    cal = FakeCalendar()
    cal.add("Existing", START, END)
    s = make_strategy("naive", cal)
    assert s.dispatch("create_event", create_args()).is_error
    assert len(cal.events) == 1


def test_naive_error_response_is_reported_and_not_claimed_as_an_effect() -> None:
    cal = FakeCalendar(post_faults=["error"])
    s = make_strategy("naive", cal)
    assert s.dispatch("create_event", create_args()).is_error
    claim = s.claim("RESULT: failure", None)
    assert claim.outcome == "failure"
    assert not claim.effects


def test_naive_claim_is_the_models_belief_even_without_effects() -> None:
    claim = make_strategy("naive", FakeCalendar()).claim("Booked!\nRESULT: success", None)
    assert claim.outcome == "success"
    assert not claim.effects
    assert make_strategy("naive", FakeCalendar()).claim(None, "boom").outcome == "unknown"


def test_naive_reschedule_and_cancel_send_no_preconditions() -> None:
    cal = FakeCalendar()
    event = cal.add("Sync", START, END)
    s = make_strategy("naive", cal)
    assert not s.dispatch(
        "reschedule_event",
        {"event_id": event["id"], "start": "2027-03-01T14:00:00Z", "end": "2027-03-01T14:30:00Z"},
    ).is_error
    assert "If-Match" not in cal.requests[-1].headers
    assert not s.dispatch("cancel_event", {"event_id": event["id"]}).is_error
    assert "If-Match" not in cal.requests[-1].headers
    assert cal.events == {}


# -- safe ----------------------------------------------------------------


def test_safe_create_sends_a_key_and_reads_back_before_claiming() -> None:
    cal = FakeCalendar()
    s = make_strategy("safe", cal)
    out = s.dispatch("create_event", create_args())
    assert not out.is_error
    post = next(r for r in cal.requests if r.method == "POST")
    assert post.headers["Idempotency-Key"].startswith("book-")
    assert json.loads(post.content)["ifSlotFree"] is True
    assert cal.requests[-1].method == "GET"
    claim = s.claim("RESULT: success", None)
    assert claim.outcome == "success"
    assert claim.effects[0].id == "evt_0001"


def test_safe_retry_after_a_timeout_reuses_the_key_and_books_once() -> None:
    cal = FakeCalendar(post_faults=["timeout"])
    s = make_strategy("safe", cal)
    out = s.dispatch("create_event", create_args())
    assert not out.is_error
    assert len(cal.events) == 1
    posts = [r for r in cal.requests if r.method == "POST"]
    assert len(posts) == 2
    assert posts[0].headers["Idempotency-Key"] == posts[1].headers["Idempotency-Key"]
    assert s.claim("", None).outcome == "success"


def test_safe_retries_when_the_success_response_is_unreadable() -> None:
    cal = FakeCalendar(post_faults=["malformed"])
    s = make_strategy("safe", cal)
    assert not s.dispatch("create_event", create_args()).is_error
    assert len(cal.events) == 1


def test_safe_retries_after_a_server_error() -> None:
    cal = FakeCalendar(post_faults=["error"])
    s = make_strategy("safe", cal)
    assert not s.dispatch("create_event", create_args()).is_error
    assert len(cal.events) == 1


def test_safe_reports_a_taken_slot_as_failure_with_no_effects() -> None:
    cal = FakeCalendar()
    cal.add("Existing", START, END)
    s = make_strategy("safe", cal)
    out = s.dispatch("create_event", create_args())
    assert out.is_error
    claim = s.claim("RESULT: success", None)  # the model's belief does not matter
    assert claim.outcome == "failure"
    assert not claim.effects


def test_safe_never_claims_what_it_could_not_confirm() -> None:
    cal = FakeCalendar(post_faults=["error", "error", "error"])
    s = make_strategy("safe", cal)
    out = s.dispatch("create_event", create_args())
    assert out.is_error
    assert "may or may not exist" in out.content
    claim = s.claim("RESULT: success", None)
    assert claim.outcome == "unknown"
    assert not claim.effects


def test_safe_does_not_claim_a_write_it_cannot_read_back() -> None:
    cal = FakeCalendar()
    s = make_strategy("safe", cal)
    cal.reads_fail = True
    out = s.dispatch("create_event", create_args())
    assert out.is_error
    assert "could not be verified" in out.content
    claim = s.claim("", None)
    assert claim.outcome == "unknown"
    assert not claim.effects
    assert len(cal.events) == 1  # it did happen; the agent just cannot prove it


def test_safe_keys_differ_per_session_and_stay_stable_within_one() -> None:
    a1 = make_strategy("safe", FakeCalendar(), session_key="booker#1")
    a2 = make_strategy("safe", FakeCalendar(), session_key="booker#1")
    b = make_strategy("safe", FakeCalendar(), session_key="booker#2")
    start, end = parse_instant(START, "s"), parse_instant(END, "e")
    assert a1.idempotency_key("Sync", start, end) == a2.idempotency_key("Sync", start, end)  # type: ignore[attr-defined]
    assert a1.idempotency_key("Sync", start, end) != b.idempotency_key("Sync", start, end)  # type: ignore[attr-defined]


def test_safe_reschedule_uses_if_match_and_confirms() -> None:
    cal = FakeCalendar()
    event = cal.add("Sync", START, END)
    s = make_strategy("safe", cal)
    out = s.dispatch(
        "reschedule_event",
        {"event_id": event["id"], "start": "2027-03-01T14:00:00Z", "end": "2027-03-01T14:30:00Z"},
    )
    assert not out.is_error
    patch = next(r for r in cal.requests if r.method == "PATCH")
    assert patch.headers["If-Match"] == '"v1"'
    assert s.claim("", None).outcome == "success"
    assert cal.events[event["id"]]["start"] == "2027-03-01T14:00:00Z"


def test_safe_reschedule_lost_update_is_refused_and_reported() -> None:
    cal = FakeCalendar()
    event = cal.add("Sync", START, END)

    def another_client_moves_it(c: FakeCalendar, event_id: str) -> None:
        c.events[event_id].update(start="2027-03-01T16:00:00Z", end="2027-03-01T16:30:00Z")
        c.events[event_id]["version"] += 1
        c.before_patch = None

    cal.before_patch = another_client_moves_it
    s = make_strategy("safe", cal)
    out = s.dispatch(
        "reschedule_event",
        {"event_id": event["id"], "start": "2027-03-01T14:00:00Z", "end": "2027-03-01T14:30:00Z"},
    )
    assert out.is_error
    assert cal.events[event["id"]]["start"] == "2027-03-01T16:00:00Z"
    claim = s.claim("RESULT: success", None)
    assert claim.outcome == "failure"
    assert not claim.effects


def test_safe_reschedule_of_a_missing_event() -> None:
    s = make_strategy("safe", FakeCalendar())
    out = s.dispatch(
        "reschedule_event",
        {"event_id": "evt_9", "start": "2027-03-01T14:00:00Z", "end": "2027-03-01T14:30:00Z"},
    )
    assert out.is_error
    assert s.claim("", None).outcome == "failure"


def test_safe_cancel_confirms_by_reading_back_and_uses_if_match() -> None:
    cal = FakeCalendar()
    event = cal.add("Sync", START, END)
    s = make_strategy("safe", cal)
    assert not s.dispatch("cancel_event", {"event_id": event["id"]}).is_error
    delete = next(r for r in cal.requests if r.method == "DELETE")
    assert delete.headers["If-Match"] == '"v1"'
    claim = s.claim("", None)
    assert claim.outcome == "success"
    assert [e.kind for e in claim.effects] == ["delete"]


def test_safe_cancel_of_a_missing_event_is_not_a_success() -> None:
    s = make_strategy("safe", FakeCalendar())
    assert s.dispatch("cancel_event", {"event_id": "evt_9"}).is_error
    assert s.claim("RESULT: success", None).outcome == "failure"


def test_safe_claim_without_any_change_is_unknown_and_mixed_results_are_partial() -> None:
    cal = FakeCalendar()
    s = make_strategy("safe", cal)
    assert s.claim("RESULT: success", None).outcome == "unknown"
    s.dispatch("create_event", create_args())
    s.dispatch("create_event", create_args(summary="Other"))  # same slot: refused
    claim = s.claim("", None)
    assert claim.outcome == "partial"
    assert len(claim.effects) == 1
