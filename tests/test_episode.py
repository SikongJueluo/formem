"""Tests for provenance checks and the published episode Markdown."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
import yaml

from formem.episode import (
    InvalidEpisode,
    episode_path,
    render_episode,
    render_residual,
    residual_path,
    uncovered,
    validate_episode,
)
from formem.events import RawEvent
from formem.evidence import build_batch

START = datetime(2026, 12, 16, 3, 0, tzinfo=UTC)


def make_event(turn: int, messages: tuple[tuple[str, str], ...]) -> RawEvent:
    """One turn of evidence delivered at a fixed receipt time."""
    return RawEvent.from_request(
        {
            "v": 1,
            "session_id": "session-1",
            "turn": turn,
            "cwd": "/work/project",
            "messages": [{"role": role, "text": text} for role, text in messages],
        },
        received_at=START + timedelta(minutes=turn),
    )


def make_batch():
    """Two turns: two proposals, then a short '同意' that answers only the second."""
    first = make_event(
        3,
        (
            ("user", "这一轮先做服务端闭环"),
            ("assistant", "建议先保留证据，再切换召回"),
            ("assistant", "另外也可以先切召回，再补证据"),
        ),
    )
    second = make_event(4, (("user", "同意"), ("assistant", "好，开始实现")))
    return build_batch("repo:/work/project", [first, second], {})


def claim(text: str, *refs: int) -> dict:
    """One claim for the structured payload."""
    return {"text": text, "evidence": list(refs)}


def payload(**overrides: object) -> dict:
    """A minimal valid draft."""
    draft: dict[str, object] = {
        "problem": claim("要让新会话能回忆一段经历", 1),
        "conditions": [],
        "steps": [{"kind": "attempt", "text": "先保留证据", "evidence": [2]}],
        "outcome": "resolved",
        "facts": [claim("召回要能追溯", 2)],
        "decisions": [],
        "inferences": [],
        "associations": [],
    }
    draft.update(overrides)
    return draft


def decision(
    proposal_ref: int,
    response_ref: int,
    *,
    quotes: tuple[str, ...],
    confirmed: bool = True,
    response: str = "同意",
) -> dict:
    """One decision citing a proposal and the answer."""
    return {
        "proposal": "另外也可以先切召回，再补证据",
        "response": response,
        "confirmed": confirmed,
        "quotes": list(quotes),
        "evidence": [proposal_ref, response_ref],
    }


def test_valid_draft_keeps_every_sourced_claim() -> None:
    content = validate_episode(payload(decisions=[decision(3, 4, quotes=("另外也可以先切召回", "同意"))]), make_batch())

    assert content.problem.refs == (1,)
    assert content.outcome == "resolved"
    assert content.decisions[0].confirmed is True
    assert content.rejected == ()


def test_citation_outside_the_batch_is_ignored() -> None:
    content = validate_episode(payload(facts=[claim("无法核实的结论", 99)]), make_batch())

    assert content.facts == ()
    assert any("outside this batch" in reason for reason in content.rejected)


def test_a_claim_without_a_resolvable_citation_drops_the_claim() -> None:
    content = validate_episode(payload(associations=[claim("应该也能用在别的项目", 99)]), make_batch())

    assert content.associations == ()


def test_a_draft_without_a_citable_problem_is_refused() -> None:
    with pytest.raises(InvalidEpisode):
        validate_episode(payload(problem=claim("无出处", 99)), make_batch())


def test_short_answer_pointing_at_the_immediately_preceding_proposal_is_confirmed() -> None:
    content = validate_episode(payload(decisions=[decision(3, 4, quotes=("另外也可以先切召回", "同意"))]), make_batch())

    assert content.decisions[0].confirmed is True


def test_short_answer_pointing_at_an_earlier_proposal_is_left_unverified() -> None:
    content = validate_episode(
        payload(decisions=[decision(2, 4, quotes=("建议先保留证据，再切换召回", "同意"), confirmed=True)]),
        make_batch(),
    )

    assert content.decisions[0].confirmed is None
    assert any("does not point at this proposal" in reason for reason in content.rejected)
    rendered = render_episode(content, make_batch(), model="deepseek-v4-pro", usage_id="usage-1")
    assert "待核实" in rendered


def test_a_short_agreement_overrides_a_model_false_on_the_preceding_proposal() -> None:
    content = validate_episode(
        payload(decisions=[decision(3, 4, quotes=("另外也可以先切召回", "同意"), confirmed=False)]),
        make_batch(),
    )

    assert content.decisions[0].confirmed is True
    assert any("agrees with the preceding proposal" in reason for reason in content.rejected)
    rendered = render_episode(content, make_batch(), model="deepseek-v4-pro", usage_id="usage-1")
    assert "已确认" in rendered
    assert "未获确认" not in rendered


def test_a_short_agreement_without_its_quote_stays_unverified() -> None:
    content = validate_episode(
        payload(decisions=[decision(3, 4, quotes=("另外也可以先切召回",), confirmed=False)]),
        make_batch(),
    )

    assert content.decisions[0].confirmed is None
    assert any("not quoted from the evidence" in reason for reason in content.rejected)


def test_confirmation_without_the_response_quoted_is_left_unverified() -> None:
    content = validate_episode(payload(decisions=[decision(3, 4, quotes=("另外也可以先切召回",))]), make_batch())

    assert content.decisions[0].confirmed is None
    assert any("not quoted from the evidence" in reason for reason in content.rejected)


def test_a_quote_missing_from_the_evidence_is_dropped() -> None:
    content = validate_episode(
        payload(decisions=[decision(3, 4, quotes=("另外也可以先切召回", "同意", "并且全局召回"))]),
        make_batch(),
    )

    assert content.decisions[0].quotes == ("另外也可以先切召回", "同意")


def test_a_decision_without_both_sides_is_dropped() -> None:
    content = validate_episode(
        payload(decisions=[{**decision(3, 4, quotes=("同意",)), "evidence": [3, 2]}]),
        make_batch(),
    )

    assert content.decisions == ()


def test_an_expectation_must_appear_verbatim_in_its_evidence() -> None:
    invented = validate_episode(
        payload(steps=[{"kind": "attempt", "text": "先保留证据", "expectation": "预计一次就能通过", "evidence": [1]}]),
        make_batch(),
    )
    stated = validate_episode(
        payload(
            steps=[{"kind": "attempt", "text": "先保留证据", "expectation": "先做服务端闭环", "evidence": [1]}],
        ),
        make_batch(),
    )

    assert invented.steps[0].expectation is None
    assert stated.steps[0].expectation == "先做服务端闭环"


def test_render_publishes_citations_coverage_and_residual_reference() -> None:
    content = validate_episode(payload(decisions=[decision(3, 4, quotes=("另外也可以先切召回", "同意"))]), make_batch())
    formed = episode_path(make_batch(), "daily", "Asia/Shanghai")
    residual = residual_path(make_batch(), make_batch().events[1], "daily", "Asia/Shanghai")

    rendered = render_episode(
        content,
        make_batch(),
        model="deepseek-v4-pro",
        usage_id="usage-1",
        residual_paths=(residual,),
    )

    header = yaml.safe_load(rendered.split("---\n")[1])
    assert header["status"] == "formed"
    assert header["project"] == "repo:/work/project"
    assert header["turns"] == [3, 4]
    assert header["residual_paths"] == [residual]
    assert header["covered"] == [
        {"event_id": "session-1:3", "messages": [0, 1, 2]},
        {"event_id": "session-1:4", "messages": [0]},
    ]
    assert [citation["id"] for citation in header["citations"]] == ["E1", "E2", "E3", "E4"]
    assert "[E1]" in rendered
    assert "已确认" in rendered
    assert formed.startswith("daily/")
    assert residual.startswith("daily/")


def test_uncovered_fragments_become_the_residual_note() -> None:
    content = validate_episode(payload(), make_batch())
    remaining = uncovered(content, make_batch())

    assert remaining == {"session-1:3": (2,), "session-1:4": (0, 1)}

    event = make_batch().events[1]
    rendered = render_residual(event, remaining["session-1:4"], project="repo:/work/project", formed_path="daily/x.md")
    header = yaml.safe_load(rendered.split("---\n")[1])
    assert header["status"] == "residual"
    assert header["fragments"] == [0, 1]
    assert "好，开始实现" in rendered


def test_a_fully_covered_turn_needs_no_residual() -> None:
    full = validate_episode(
        payload(
            decisions=[decision(3, 4, quotes=("另外也可以先切召回", "同意"))],
            steps=[{"kind": "result", "text": "开始实现", "evidence": [5]}],
        ),
        make_batch(),
    )

    assert uncovered(full, make_batch()) == {}


def _decision_batch(response_text: str):
    """One turn whose only user answer is the given text."""
    event = make_event(
        3,
        (
            ("user", "这轮先做什么"),
            ("assistant", "建议先保留证据，再切换召回"),
            ("user", response_text),
            ("assistant", "好"),
        ),
    )
    return build_batch("repo:/work/project", [event], {})


def test_a_response_that_is_not_the_users_own_line_drops_the_decision() -> None:
    draft_payload = payload(
        decisions=[
            {
                "proposal": "建议先保留证据，再切换召回",
                "response": "同意",
                "confirmed": True,
                "quotes": ["建议先保留证据", "同意"],
                "evidence": [2, 3],
            },
        ],
    )

    content = validate_episode(draft_payload, _decision_batch("不同意"))

    assert content.decisions == ()
    assert any("not the user's original text" in reason for reason in content.rejected)


def test_a_rejection_is_never_published_as_confirmed() -> None:
    draft_payload = payload(
        decisions=[
            {
                "proposal": "建议先保留证据，再切换召回",
                "response": "不同意",
                "confirmed": True,
                "quotes": ["建议先保留证据", "不同意"],
                "evidence": [2, 3],
            },
        ],
    )

    content = validate_episode(draft_payload, _decision_batch("不同意"))

    assert content.decisions[0].confirmed is False
    assert any("is a rejection" in reason for reason in content.rejected)


def test_a_longer_rejection_is_never_published_as_confirmed() -> None:
    draft_payload = payload(
        decisions=[
            {
                "proposal": "建议先保留证据，再切换召回",
                "response": "同意",
                "confirmed": True,
                "quotes": ["建议先保留证据", "同意"],
                "evidence": [2, 3],
            },
        ],
    )

    content = validate_episode(draft_payload, _decision_batch("不同意，先停一下吧"))

    assert content.decisions[0].confirmed is False
    assert any("is a rejection" in reason for reason in content.rejected)


def test_a_short_rejection_with_a_model_false_stays_unconfirmed() -> None:
    content = validate_episode(
        payload(decisions=[decision(2, 3, quotes=("建议先保留证据", "不行"), confirmed=False, response="不行")]),
        _decision_batch("不行"),
    )

    assert content.decisions[0].confirmed is False
    assert content.rejected == ()


def test_a_neutral_short_answer_is_left_unverified() -> None:
    content = validate_episode(
        payload(
            decisions=[decision(2, 3, quotes=("建议先保留证据", "为什么"), confirmed=True, response="为什么")],
        ),
        _decision_batch("为什么"),
    )

    assert content.decisions[0].confirmed is None
    assert any("neither agreement nor rejection" in reason for reason in content.rejected)


def test_a_long_reply_keeps_the_model_reading() -> None:
    answer = "同意，按这个方案做吧"
    content = validate_episode(
        payload(
            decisions=[decision(2, 3, quotes=("建议先保留证据", "同意"), confirmed=False, response=answer)],
        ),
        _decision_batch(answer),
    )

    assert content.decisions[0].confirmed is False
    assert content.rejected == ()
