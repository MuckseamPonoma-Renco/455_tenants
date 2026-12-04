import json

import pytest

from packages.audit import sender_hash
from packages.db import FilingJob, MessageDecision, RawMessage, get_session
from packages.incident import source_observation as facts
from packages.incident.rules import _asset_status
from packages.llm.classifier import _normalized_output
from packages.sheets import sync, verified_additions
from packages.tasker_capture import find_recent_cross_source_duplicate
from packages.whatsapp.edited_alias import edited_equivalent


@pytest.mark.parametrize(
    ("quote", "side"),
    [
        ("Good morning, no north elevator", "north"),
        ("No south lift right now.", "south"),
    ],
)
def test_named_absence_reaches_the_filing_gate(quote, side):
    observation = facts.deterministic_live_observation(quote)
    assert observation and observation["state"] == "outage"
    assert observation["asset"] == "elevator_" + side
    assert facts.filing_condition(observation)


@pytest.mark.parametrize(
    "quote",
    [
        "No north elevator problems today.",
        "No north elevator?",
        "If there is no north elevator tomorrow, take the stairs.",
        "My friend has no north elevator in her building.",
        "No south lift yesterday.",
    ],
)
def test_named_absence_is_not_inferred_from_a_different_assertion(quote):
    assert facts.deterministic_live_observation(quote) is None
    candidate = dict(
        include=True,
        category="elevator",
        asset="elevator_north",
        state="outage",
        certainty="stated",
        time_scope="current",
        needs_review=False,
        public_summary="North elevator unavailable.",
        source_quote=quote,
    )
    assert not facts.filing_condition(candidate)


@pytest.mark.parametrize(
    ("quote", "side", "expected"),
    [
        ("North lift not going to basement.", "north", True),
        (
            "South elevator, when you get to the floor you chose, you have to press the open button.",
            "south",
            True,
        ),
        ("North elevator is not going to be modernized this week.", "north", False),
        ("Press the open button to hold the door for someone.", "south", False),
        (
            "When you get to the floor you chose, you have to press the open button to hold it for someone.",
            "south",
            False,
        ),
        ("Is the North lift not going to the basement?", "north", False),
    ],
)
def test_reviewed_floor_and_door_symptoms_have_concrete_filing_evidence(
    quote, side, expected
):
    candidate = dict(
        include=True,
        category="elevator",
        asset="elevator_" + side,
        state="malfunction",
        certainty="stated",
        time_scope="current",
        needs_review=False,
        public_summary=quote,
        source_quote=quote,
    )
    assert facts.filing_condition(candidate) is expected
    assert not facts.filing_condition(dict(candidate, time_scope="past"))
    assert not facts.filing_condition(dict(candidate, needs_review=True))


def test_quoted_fragment_cannot_turn_no_problems_into_a_city_outage():
    proposed = dict(
        include=True,
        category="elevator",
        asset="elevator_north",
        state="outage",
        certainty="stated",
        time_scope="current",
        needs_review=False,
        public_summary="North elevator unavailable.",
        source_quote="No north elevator",
    )
    bound = facts.bind(proposed, "No north elevator problems today.")
    assert "named_absence_is_only_a_fragment" in bound["validation_errors"]


@pytest.mark.parametrize(
    "source,side",
    [
        ("Good evening, north isn't running at the moment", "north"),
        ("The south lift is still not operating right now.", "south"),
        ("South isn’t working.", "south"),
    ],
)
def test_unavailable_is_consistent_for_classification_validation_and_filing(
    source, side
):
    assert _asset_status(source, side) == (True, False)
    observation = facts.deterministic_live_observation(source)
    assert (
        observation["asset"] == "elevator_" + side and observation["state"] == "outage"
    )
    assert observation["review_status"] == "completed" and facts.filing_condition(
        observation
    )


@pytest.mark.parametrize(
    "source",
    [
        "Is the south elevator not running?",
        "South wasn't running yesterday.",
        "South isn't running smoothly.",
        "If south isn't running, take the north.",
        "The south fan isn't running.",
        "South isn't running the cable today.",
    ],
)
def test_negation_does_not_invent_a_current_car_outage(source):
    assert facts.deterministic_live_observation(source) is None


def test_resumed_passenger_ride_keeps_the_event_without_closing_an_outage_or_filing():
    source = "We were stuck in the lift for a few minutes. We used the call button and then it moved again."
    exact = facts.deterministic_live_observation(source)
    assert (exact["state"], exact["time_scope"], exact["asset"]) == (
        "condition",
        "past",
        None,
    )
    assert "call button" in exact["public_summary"] and not facts.filing_condition(
        exact
    )
    mistaken = dict(
        include=True,
        category="elevator",
        asset=None,
        state="restoration",
        time_scope="current",
        certainty="stated",
        source_quote=source,
        public_summary="Elevator back in service.",
        needs_review=False,
        context_message_ids=[],
    )
    result = _normalized_output(
        dict(
            observation=mistaken,
            is_issue=True,
            signal_type="report",
            category="elevator",
            asset=None,
            event_type="restore",
            close_incident=True,
            needs_review=False,
            severity=2,
            confidence=90,
            refers_to_open_incident=True,
            title="Elevator restored",
            summary=mistaken["public_summary"],
        ),
        message_text=source,
    )
    assert result["source_rule"]["provider_observation"] == mistaken
    assert result["close_incident"] is False
    assert result["observation"]["public_summary"] == exact["public_summary"]


@pytest.mark.parametrize(
    "source",
    [
        "I am stuck in the elevator and it isn't moving.",
        "We were stuck in the lift and it never started moving again.",
        "We were stuck in the lift and then it moved again but now it is stuck.",
        "If I got stuck in the lift and then it moved again, what should I do?",
        "I got stuck in traffic and then it moved again.",
    ],
)
def test_current_or_unrelated_event_is_never_relabeled_as_a_passed_stop(source):
    assert facts.deterministic_live_observation(source) is None


def test_prior_service_reference_requires_the_question_and_no_present_visit():
    from packages.incident.service_referral import prior_referral_question

    answer = "Yes! And they arranged to get the electrician to fix it"
    earlier = "Has anyone ever had a broken outlet? Who fixed it?"
    context = [
        {
            "message_id": "question",
            "ts_epoch": 500,
            "text": earlier,
            "source_sha256": facts.source_hash(earlier),
        },
        {"target_metadata": {"epoch": 500}},
    ]
    assert prior_referral_question(answer, context)["message_id"] == "question"
    assert prior_referral_question(answer + " and she is here now.", context) is None
    assert (
        prior_referral_question(
            answer,
            context
            + [dict(context[0], message_id="another", text="When are they here?")],
        )
        is None
    )
    assert (
        prior_referral_question(
            answer, [dict(context[0], text="Is your outlet broken today?"), context[1]]
        )
        is None
    )


def test_edited_spacing_alias_requires_the_right_time_room_and_witness(client):
    live = "In the lobby , the north door needs a second press to open."
    archive = "In the lobby, the north door needs a second press to open. <This message was edited>"
    minute = 18000

    def raw(mid, who, body, when, origin):
        return RawMessage(
            message_id=mid,
            chat_name="Fixture",
            sender=who,
            sender_hash=sender_hash(who),
            text=body,
            ts_epoch=when,
            source=origin,
        )

    with get_session() as s:
        s.add(raw("live", "Phone", live, minute, "whatsapp_web"))
        s.flush()

        def find(who="Phone", stamp=minute + 18, room="Fixture", strict=False):
            return find_recent_cross_source_duplicate(
                s,
                text=archive,
                ts_epoch=stamp,
                sender=who,
                chat_name=room,
                require_same_witness=strict,
                sources=("whatsapp_web",),
            )

        assert (
            find().message_id == "live"
            and find(room="Other") is None
            and find(stamp=minute + 65) is None
        )
        assert find("Display") is None
        for i, text in enumerate(
            (
                "A completely different, earlier observation about the building.",
                "An independent observation made during a different minute.",
            ),
            1,
        ):
            when = minute - 60 * i
            s.add_all(
                [
                    raw(f"old-{i}", "Display", text, when + 2, "zip_import"),
                    raw(f"web-{i}", "Phone", text, when, "whatsapp_web"),
                ]
            )
        s.flush()
        assert (
            find("Display").message_id == "live"
            and find("Display", strict=True) is None
        )
        s.add(raw("other", "Another resident", live, minute, "whatsapp_web"))
        s.flush()
        assert find("Display") is None
    assert not edited_equivalent(live, archive.replace("north", "south"))
    assert not edited_equivalent(
        "I paid 1 ,000 dollars", "I paid 1,000 dollars <This message was edited>"
    )


def test_verified_additions_use_normal_detached_rows_and_actual_writer(
    client, monkeypatch
):
    from scripts.audit_public_tenant_log import _expected_values

    monkeypatch.setenv("SOURCE_OBSERVATIONS_REQUIRED", "1")
    monkeypatch.setenv("PUBLIC_UPDATES_CHAT_NAMES", "Fixture")
    monkeypatch.setattr(sync, "_public_sheet_id", lambda: "fixture")
    monkeypatch.setattr(sync, "_service", lambda: object())
    grid = [verified_additions.cells(row) for row in _expected_values()]
    stext = "North lift out."
    with get_session() as s:
        raw = RawMessage(
            message_id="source",
            chat_name="Fixture",
            sender_hash="tester",
            source="whatsapp_web",
            text=stext,
            ts_epoch=1700000000,
        )
        obs = facts.deterministic_live_observation(stext)
        d = MessageDecision(
            message_id="source",
            chosen_source="source_observation",
            is_issue=True,
            category="elevator",
            event_type="outage",
            final_json=json.dumps({"observation": obs}),
            llm_json='{"review_status":"completed"}',
        )
        s.add(raw)
        s.flush()
        s.add(d)
        receipt = {"source": verified_additions.review_fingerprint(raw, d)}
        s.commit()
    monkeypatch.setattr(verified_additions, "read_grid", lambda *_: list(grid))
    monkeypatch.setattr(sync, "_unmerge_tab_range", lambda *a, **kw: None)
    monkeypatch.setattr(sync, "_apply_tab_layout", lambda *a, **kw: None)

    def write(svc, sid, tab, values, **kw):
        grid[:] = [verified_additions.cells(row) for row in values]

    monkeypatch.setattr(sync, "_replace_tab_values", write)
    assert sync.sync_public_updates_to_sheets(
        record_lineage=False, verified_additions=receipt
    ) == {"added": 1, "readback_verified": True}
    assert sync.sync_public_updates_to_sheets(
        record_lineage=False, verified_additions=receipt
    ) == {"added": 0}
    with get_session() as s:
        assert s.query(FilingJob).count() == 0
