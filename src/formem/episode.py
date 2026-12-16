"""Episode publication: the model's structured draft, provenance checks, Markdown.

The model may only propose. Every citation it returns is resolved against the
evidence batch that was sent, and a claim whose citation cannot be confirmed is
either corrected (a short answer whose referent is ambiguous loses its
confirmation) or dropped. Nothing here interprets a successful tool call as a
successful task.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC
from typing import Any
from zoneinfo import ZoneInfo

import yaml

from .events import RawEvent
from .evidence import DIALOGUE, EvidenceBatch, Fragment

EPISODE_SCHEMA_VERSION = 2
FORMED = "formed"
RESIDUAL = "residual"
_OUTCOME = ("resolved", "unresolved", "insufficient")
_STEP_KINDS = ("attempt", "observation", "correction", "retry", "result")
_ROLE_LABELS = {"user": "用户", "assistant": "助手"}
_SHORT_ANSWER_LIMIT = 8
_AFFIRMATIVE = frozenset({"同意", "好的", "好", "可以", "行", "对", "是的", "是", "嗯", "继续", "没问题", "就这样"})
_NEGATIVE = frozenset({"不同意", "不行", "不要", "不对", "不", "拒绝", "算了", "暂停"})
_EXCERPT_LIMIT = 240
_DESCRIPTION_LIMIT = 160
_HEADER_WIDTH = 1_000_000
_STEP_LABELS = {
    "attempt": "尝试",
    "observation": "观察",
    "correction": "修正",
    "retry": "复验",
    "result": "结果",
}
_OUTCOME_LABELS = {
    "resolved": "已解决",
    "unresolved": "未解决",
    "insufficient": "证据不足",
}


class InvalidEpisode(ValueError):
    """The model's payload does not have the shape the schema promised."""


@dataclass(frozen=True)
class Claim:
    """One sourced statement."""

    text: str
    refs: tuple[int, ...]


@dataclass(frozen=True)
class Step:
    """One ordered moment of the episode."""

    kind: str
    text: str
    refs: tuple[int, ...]
    expectation: str | None = None


@dataclass(frozen=True)
class Decision:
    """A proposal and the response it actually received."""

    proposal: str
    response: str
    refs: tuple[int, ...]
    confirmed: bool | None
    quotes: tuple[str, ...] = ()


@dataclass(frozen=True)
class Inference:
    """A conclusion the evidence only supports provisionally."""

    text: str
    uncertainty: str
    refs: tuple[int, ...]


@dataclass(frozen=True)
class EpisodeContent:
    """A validated episode: what may be published, plus what was dropped."""

    problem: Claim
    conditions: tuple[Claim, ...]
    steps: tuple[Step, ...]
    outcome: str
    facts: tuple[Claim, ...]
    decisions: tuple[Decision, ...]
    inferences: tuple[Inference, ...]
    associations: tuple[Claim, ...]
    notes: str | None
    rejected: tuple[str, ...]

    def used_refs(self) -> tuple[int, ...]:
        """Every number this episode cites, deduplicated in order."""
        numbers: list[int] = []
        for claim in (self.problem, *self.conditions, *self.facts, *self.associations):
            numbers.extend(claim.refs)
        for step in self.steps:
            numbers.extend(step.refs)
        for decision in self.decisions:
            numbers.extend(decision.refs)
        for inference in self.inferences:
            numbers.extend(inference.refs)
        return tuple(dict.fromkeys(numbers))

    def covered(self, batch: EvidenceBatch) -> dict[str, tuple[int, ...]]:
        """Message indices each event had covered, in the batch's own numbering."""
        per_event: dict[str, list[int]] = {}
        for number in self.used_refs():
            fragment = batch.resolve(number)
            if fragment is None or fragment.kind != DIALOGUE or fragment.event_id is None:
                continue
            if fragment.index is None:
                continue
            per_event.setdefault(fragment.event_id, []).append(fragment.index)
        return {event_id: tuple(sorted(set(indices))) for event_id, indices in per_event.items()}


def _claim_schema(description: str) -> dict[str, Any]:
    return {
        "type": "object",
        "additionalProperties": False,
        "properties": {
            "text": {"type": "string", "description": description},
            "evidence": {
                "type": "array",
                "minItems": 1,
                "items": {"type": "integer", "minimum": 1},
                "description": "支持这条陈述的证据编号；只能使用给定列表中的编号",
            },
        },
        "required": ["text", "evidence"],
    }


EPISODE_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "properties": {
        "problem": _claim_schema("用户当时要解决的问题或目标，用自己的话概括，不要编造"),
        "conditions": {"type": "array", "items": _claim_schema("当时已知的条件、约束或前提")},
        "steps": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "properties": {
                    "kind": {"type": "string", "enum": list(_STEP_KINDS)},
                    "text": {"type": "string", "description": "这一步做了什么、看到什么或改了什么"},
                    "expectation": {
                        "type": "string",
                        "description": "只有证据里事前明确说过预期时才填写，且必须能在这条证据原文中找到",
                    },
                    "evidence": {"type": "array", "minItems": 1, "items": {"type": "integer", "minimum": 1}},
                },
                "required": ["kind", "text", "evidence"],
            },
        },
        "outcome": {
            "type": "string",
            "enum": list(_OUTCOME),
            "description": "resolved 已解决；unresolved 未解决；insufficient 证据不足",
        },
        "facts": {"type": "array", "items": _claim_schema("有出处的事实")},
        "decisions": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "properties": {
                    "proposal": {"type": "string", "description": "此前提出的方案或判断，用自己的话概括"},
                    "response": {"type": "string", "description": "用户对它的回应；短答应照抄"},
                    "confirmed": {
                        "type": "boolean",
                        "description": "回应是否明确针对这条提议；指代不明时也不能猜",
                    },
                    "quotes": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "提议与回应各自最小必要的原文片段，必须能在证据里原文找到",
                    },
                    "evidence": {"type": "array", "minItems": 2, "items": {"type": "integer", "minimum": 1}},
                },
                "required": ["proposal", "response", "confirmed", "quotes", "evidence"],
            },
        },
        "inferences": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "properties": {
                    "text": {"type": "string"},
                    "uncertainty": {"type": "string", "description": "这条推断的不确定之处"},
                    "evidence": {"type": "array", "minItems": 1, "items": {"type": "integer", "minimum": 1}},
                },
                "required": ["text", "uncertainty", "evidence"],
            },
        },
        "associations": {"type": "array", "items": _claim_schema("值得在别的经历里追问的线索，标明是事后归纳")},
        "notes": {"type": "string", "description": "无法归入以上分类但需要保留的说明"},
    },
    "required": ["problem", "steps", "outcome", "facts", "decisions", "inferences", "associations"],
}


def validate_episode(payload: Mapping[str, Any], batch: EvidenceBatch) -> EpisodeContent:
    """Resolve the draft against the batch, correcting or dropping unproven claims."""
    rejected: list[str] = []
    problem = _claim(payload.get("problem"), batch, rejected, "problem")
    if problem is None:
        raise InvalidEpisode("the draft has no citable problem statement")
    outcome = payload.get("outcome")
    if outcome not in _OUTCOME:
        rejected.append(f"outcome: dropped unknown value {outcome!r}")
        outcome = "insufficient"
    notes = payload.get("notes")
    return EpisodeContent(
        problem=problem,
        conditions=_claims(payload.get("conditions"), batch, rejected, "conditions"),
        steps=_steps(payload.get("steps"), batch, rejected),
        outcome=str(outcome),
        facts=_claims(payload.get("facts"), batch, rejected, "facts"),
        decisions=_decisions(payload.get("decisions"), batch, rejected),
        inferences=_inferences(payload.get("inferences"), batch, rejected),
        associations=_claims(payload.get("associations"), batch, rejected, "associations"),
        notes=notes if isinstance(notes, str) and notes.strip() else None,
        rejected=tuple(rejected),
    )


def episode_path(batch: EvidenceBatch, daily_dir: str, timezone_name: str | None = None) -> str:
    """Workspace-relative path of this batch's formed episode."""
    day = _day(batch.events[0], timezone_name)
    digest = hashlib.sha256(batch.key.encode("utf-8")).hexdigest()[:16]
    return f"{daily_dir.strip('/')}/{day}/episode-{digest}.md"


def residual_path(batch: EvidenceBatch, event: RawEvent, daily_dir: str, timezone_name: str | None = None) -> str:
    """Workspace-relative path of the part of one turn the episode did not cover."""
    day = _day(batch.events[0], timezone_name)
    digest = hashlib.sha256(f"{batch.key}|residual|{event.event_id}".encode()).hexdigest()[:16]
    return f"{daily_dir.strip('/')}/{day}/episode-{digest}.md"


def uncovered(content: EpisodeContent, batch: EvidenceBatch) -> dict[str, tuple[int, ...]]:
    """Per event, the message indices the episode left unaccounted."""
    covered = content.covered(batch)
    remaining: dict[str, tuple[int, ...]] = {}
    for event in batch.events:
        used = set(covered.get(event.event_id, ()))
        indices = tuple(index for index in range(len(event.messages)) if index not in used)
        if indices:
            remaining[event.event_id] = indices
    return remaining


def render_episode(
    content: EpisodeContent,
    batch: EvidenceBatch,
    *,
    model: str,
    usage_id: str,
    residual_paths: tuple[str, ...] = (),
) -> str:
    """Render the published Markdown, with frontmatter readers and citations can use."""
    header = {
        "name": _single_line(f"Episode {batch.session_id} turns {batch.turns[0]}-{batch.turns[-1]}"),
        "description": _single_line(content.problem.text)[:_DESCRIPTION_LIMIT],
        "kind": "episode",
        "status": FORMED,
        "schema_version": EPISODE_SCHEMA_VERSION,
        "occurred_at": batch.events[0].received_at.isoformat(),
        "workspace": batch.cwd or "",
        "project": batch.project,
        "session_id": batch.session_id,
        "turns": list(batch.turns),
        "model": model,
        "usage_id": usage_id,
        "citations": _citations(content, batch),
        "covered": _covered_header(content, batch),
        "residual_paths": list(residual_paths),
        "outcome": content.outcome,
    }
    dumped = yaml.safe_dump(header, allow_unicode=True, sort_keys=False, width=_HEADER_WIDTH)
    return f"---\n{dumped}---\n\n" + "\n".join(_body(content, batch)) + "\n"


def render_residual(
    event: RawEvent,
    indices: tuple[int, ...],
    *,
    project: str,
    formed_path: str,
) -> str:
    """Render the text of one turn that a formed episode did not cover."""
    header = {
        "name": _single_line(f"Episode residual {event.session_id} turn {event.turn}"),
        "description": _single_line(_first_user_line(event)),
        "kind": "episode",
        "status": RESIDUAL,
        "schema_version": EPISODE_SCHEMA_VERSION,
        "occurred_at": event.received_at.isoformat(),
        "workspace": event.cwd or "",
        "project": project,
        "session_id": event.session_id,
        "evidence_event_id": event.event_id,
        "fragments": list(indices),
        "covered_by": formed_path,
    }
    parts = ["未被某段情景覆盖的原文，保留以便单独召回。", ""]
    for index in indices:
        message = event.messages[index]
        parts.extend([f"**{_ROLE_LABELS[message.role]}**", "", message.text, ""])
    dumped = yaml.safe_dump(header, allow_unicode=True, sort_keys=False, width=_HEADER_WIDTH)
    return f"---\n{dumped}---\n\n" + "\n".join(parts).rstrip() + "\n"


def _body(content: EpisodeContent, batch: EvidenceBatch) -> list[str]:
    lines = ["## 问题", "", _marked(content.problem, batch), ""]
    if content.conditions:
        lines.extend(["## 当时条件", ""])
        lines.extend(f"- {_marked(claim, batch)}" for claim in content.conditions)
        lines.append("")
    lines.extend(["## 经过", ""])
    for step in content.steps:
        expectation = f"（事前预期：{step.expectation}）" if step.expectation else ""
        lines.append(f"- **{_STEP_LABELS[step.kind]}**：{step.text}{expectation} {_markers(step.refs, batch)}")
    if not content.steps:
        lines.append("- 证据里没有可辨认的经过。")
    lines.extend(["", f"**结果**：{_OUTCOME_LABELS[content.outcome]}", ""])
    if content.facts:
        lines.extend(["## 事实", ""])
        lines.extend(f"- {_marked(claim, batch)}" for claim in content.facts)
        lines.append("")
    if content.decisions:
        lines.extend(["## 决定", ""])
        for decision in content.decisions:
            lines.append(f"- 提议：{decision.proposal} {_markers(decision.refs, batch)}")
            lines.append(f"  回应：{decision.response}")
            lines.append(f"  确认：{_confirmation(decision)}")
            for quote in decision.quotes:
                lines.append(f"  原文：「{quote}」")
        lines.append("")
    if content.inferences:
        lines.extend(["## 推断", ""])
        lines.extend(
            f"- {inference.text} {_markers(inference.refs, batch)}（不确定：{inference.uncertainty}）"
            for inference in content.inferences
        )
        lines.append("")
    if content.associations:
        lines.extend(["## 联想线索", ""])
        lines.extend(f"- 事后归纳：{_marked(claim, batch)}" for claim in content.associations)
        lines.append("")
    lines.extend(["## 依据", ""])
    for number in content.used_refs():
        fragment = batch.resolve(number)
        if fragment is not None:
            lines.append(f"- {_evidence_line(fragment)}")
    if content.notes:
        lines.extend(["", "## 备注", "", content.notes])
    return lines


def _marked(claim: Claim, batch: EvidenceBatch) -> str:
    return f"{claim.text} {_markers(claim.refs, batch)}"


def _markers(refs: tuple[int, ...], batch: EvidenceBatch) -> str:
    return "".join(f"[{fragment.token}]" for number in refs if (fragment := batch.resolve(number)) is not None)


def _evidence_line(fragment: Fragment) -> str:
    if fragment.kind == DIALOGUE:
        role = _ROLE_LABELS.get(fragment.role or "", fragment.role or "")
        return f"{fragment.token} 第{fragment.turn}轮 {role}：「{_excerpt(fragment.text)}」"
    return f"{fragment.token} 第{fragment.turn}轮 调用 {fragment.name}（{fragment.status}）"


def _excerpt(text: str) -> str:
    collapsed = " ".join(text.split())
    return collapsed if len(collapsed) <= _EXCERPT_LIMIT else collapsed[:_EXCERPT_LIMIT] + "…"


def _confirmation(decision: Decision) -> str:
    if decision.confirmed is True:
        return "已确认"
    if decision.confirmed is False:
        return "未获确认"
    return "待核实（指代不明或缺少原文）"


def _citations(content: EpisodeContent, batch: EvidenceBatch) -> list[dict[str, Any]]:
    citations: list[dict[str, Any]] = []
    for number in content.used_refs():
        fragment = batch.resolve(number)
        if fragment is None:
            continue
        entry: dict[str, Any] = {"id": fragment.token, "source": fragment.kind}
        if fragment.kind == DIALOGUE:
            entry.update({"event_id": fragment.event_id, "message": fragment.index, "role": fragment.role})
        else:
            entry.update({"turn": fragment.turn, "call_id": fragment.call_id, "name": fragment.name, "status": fragment.status})
        citations.append(entry)
    return citations


def _covered_header(content: EpisodeContent, batch: EvidenceBatch) -> list[dict[str, Any]]:
    return [{"event_id": event_id, "messages": list(indices)} for event_id, indices in content.covered(batch).items()]


def _claim(raw: Any, batch: EvidenceBatch, rejected: list[str], label: str) -> Claim | None:
    if not isinstance(raw, Mapping):
        rejected.append(f"{label}: dropped a non-object claim")
        return None
    text = raw.get("text")
    if not isinstance(text, str) or not text.strip():
        rejected.append(f"{label}: dropped a claim without text")
        return None
    refs = _refs(raw.get("evidence"), batch, rejected, label)
    if not refs:
        rejected.append(f"{label}: dropped a claim without valid evidence")
        return None
    return Claim(text=text.strip(), refs=refs)


def _claims(raw: Any, batch: EvidenceBatch, rejected: list[str], label: str) -> tuple[Claim, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, list):
        rejected.append(f"{label}: dropped a non-list section")
        return ()
    claims: list[Claim] = []
    for item in raw:
        claim = _claim(item, batch, rejected, label)
        if claim is not None:
            claims.append(claim)
    return tuple(claims)


def _steps(raw: Any, batch: EvidenceBatch, rejected: list[str]) -> tuple[Step, ...]:
    if not isinstance(raw, list):
        rejected.append("steps: dropped a non-list section")
        return ()
    steps: list[Step] = []
    for item in raw:
        if not isinstance(item, Mapping):
            rejected.append("steps: dropped a non-object step")
            continue
        kind = item.get("kind")
        text = item.get("text")
        if kind not in _STEP_KINDS or not isinstance(text, str) or not text.strip():
            rejected.append("steps: dropped a step without a known kind or text")
            continue
        refs = _refs(item.get("evidence"), batch, rejected, "steps")
        if not refs:
            rejected.append("steps: dropped a step without valid evidence")
            continue
        steps.append(Step(kind=str(kind), text=text.strip(), refs=refs, expectation=_expectation(item, refs, batch)))
    return tuple(steps)


def _expectation(item: Mapping[str, Any], refs: tuple[int, ...], batch: EvidenceBatch) -> str | None:
    """Keep a stated expectation only when the same evidence contains it verbatim."""
    raw = item.get("expectation")
    if not isinstance(raw, str) or not raw.strip():
        return None
    normalized = _normalize(raw)
    for number in refs:
        fragment = batch.resolve(number)
        if fragment is not None and normalized in _normalize(fragment.text):
            return raw.strip()
    return None


def _decisions(raw: Any, batch: EvidenceBatch, rejected: list[str]) -> tuple[Decision, ...]:
    if not isinstance(raw, list):
        rejected.append("decisions: dropped a non-list section")
        return ()
    decisions: list[Decision] = []
    for item in raw:
        if not isinstance(item, Mapping):
            rejected.append("decisions: dropped a non-object decision")
            continue
        proposal = item.get("proposal")
        response = item.get("response")
        confirmed = item.get("confirmed")
        if not isinstance(proposal, str) or not isinstance(response, str) or not isinstance(confirmed, bool):
            rejected.append("decisions: dropped a decision missing proposal, response or confirmed")
            continue
        refs = _refs(item.get("evidence"), batch, rejected, "decisions")
        decision = _decision(proposal, response, confirmed, refs, item.get("quotes"), batch, rejected)
        if decision is not None:
            decisions.append(decision)
    return tuple(decisions)


def _decision(
    proposal: str,
    response: str,
    confirmed: bool,
    refs: tuple[int, ...],
    raw_quotes: Any,
    batch: EvidenceBatch,
    rejected: list[str],
) -> Decision | None:
    fragments = [batch.resolve(number) for number in refs]
    proposals = [fragment for fragment in fragments if fragment and fragment.kind == DIALOGUE and fragment.role == "assistant"]
    responses = [fragment for fragment in fragments if fragment and fragment.kind == DIALOGUE and fragment.role == "user"]
    if not proposals or not responses:
        rejected.append("decisions: dropped a decision that does not cite both a proposal and a user response")
        return None
    proposal_fragment = proposals[-1]
    response_fragment = responses[0]
    if proposal_fragment.number >= response_fragment.number:
        rejected.append("decisions: dropped a decision whose proposal does not precede the response")
        return None
    if not _response_matches(response, response_fragment):
        rejected.append("decisions: dropped a decision whose response is not the user's original text")
        return None
    quotes = tuple(
        quote.strip()
        for quote in (raw_quotes if isinstance(raw_quotes, list) else ())
        if isinstance(quote, str) and quote.strip()
    )
    kept = tuple(
        quote
        for quote in quotes
        if any(_normalize(quote) in _normalize(fragment.text) for fragment in (proposal_fragment, response_fragment))
    )
    if len(kept) != len(quotes):
        rejected.append(f"decisions: dropped {len(quotes) - len(kept)} quote(s) missing from the cited evidence")
    quoted = _quote_covers(kept, response_fragment)
    short = _short_answer(response_fragment)
    adjacent = _immediately_preceded(batch, proposal_fragment, response_fragment)
    if short and not adjacent:
        rejected.append("decisions: short answer does not point at this proposal; confirmation left unverified")
    if not quoted:
        rejected.append("decisions: the response is not quoted from the evidence; confirmation left unverified")
    result_confirmed = _confirmation_state(
        stated=confirmed,
        short=short,
        adjacent=adjacent,
        quoted=quoted,
        polarity=_fragment_polarity(response_fragment.text),
        rejected=rejected,
    )
    return Decision(
        proposal=proposal.strip(),
        response=response.strip(),
        refs=refs,
        confirmed=result_confirmed,
        quotes=kept,
    )


def _confirmation_state(
    *,
    stated: bool,
    short: bool,
    adjacent: bool,
    quoted: bool,
    polarity: bool | None,
    rejected: list[str],
) -> bool | None:
    """Settle confirmation from the evidence's shape and the user's own words.

    A short answer can only name the proposal right before it: adjacency settles the
    referent and the user's polarity settles agreement, even when the model's boolean
    disagrees. A long reply keeps the model's reading unless the text is a rejection.
    """
    if not quoted or (short and not adjacent):
        return None
    if short:
        if polarity is None:
            rejected.append(
                "decisions: the short answer is neither agreement nor rejection; confirmation left unverified"
            )
            return None
        if polarity is True and not stated:
            rejected.append(
                "decisions: the short answer agrees with the preceding proposal; confirmation set to true"
            )
        elif polarity is False and stated:
            rejected.append("decisions: the quoted response is a rejection; confirmation set to false")
        return polarity
    if stated and polarity is False:
        rejected.append("decisions: the quoted response is a rejection; confirmation set to false")
        return False
    return stated


def _inferences(raw: Any, batch: EvidenceBatch, rejected: list[str]) -> tuple[Inference, ...]:
    if not isinstance(raw, list):
        rejected.append("inferences: dropped a non-list section")
        return ()
    inferences: list[Inference] = []
    for item in raw:
        if not isinstance(item, Mapping):
            rejected.append("inferences: dropped a non-object inference")
            continue
        text = item.get("text")
        uncertainty = item.get("uncertainty")
        if not isinstance(text, str) or not text.strip() or not isinstance(uncertainty, str):
            rejected.append("inferences: dropped an inference without text or uncertainty")
            continue
        refs = _refs(item.get("evidence"), batch, rejected, "inferences")
        if not refs:
            rejected.append("inferences: dropped an inference without valid evidence")
            continue
        inferences.append(Inference(text=text.strip(), uncertainty=uncertainty.strip() or "未说明", refs=refs))
    return tuple(inferences)


def _refs(raw: Any, batch: EvidenceBatch, rejected: list[str], label: str) -> tuple[int, ...]:
    if not isinstance(raw, list):
        return ()
    numbers: list[int] = []
    for value in raw:
        if isinstance(value, bool) or not isinstance(value, int):
            rejected.append(f"{label}: ignored a non-integer citation")
            continue
        if batch.resolve(value) is None:
            rejected.append(f"{label}: ignored citation {value} outside this batch")
            continue
        numbers.append(value)
    return tuple(dict.fromkeys(numbers))


def _short_answer(fragment: Fragment) -> bool:
    return len(_normalize(fragment.text)) <= _SHORT_ANSWER_LIMIT


def _immediately_preceded(batch: EvidenceBatch, proposal: Fragment, response: Fragment) -> bool:
    """True when no other assistant line sits between the proposal and the answer."""
    for fragment in reversed(batch.fragments[: response.number - 1]):
        if fragment.kind == DIALOGUE and fragment.role == "assistant":
            return fragment.number == proposal.number
    return False


def _response_matches(response: str, fragment: Fragment) -> bool:
    """The claimed response must be the user's own line, not a paraphrase or a substring flip."""
    claimed = _normalize(response)
    original = _normalize(fragment.text)
    if not claimed:
        return False
    if len(original) <= _SHORT_ANSWER_LIMIT:
        return claimed == original
    return claimed in original or original in claimed


def _fragment_polarity(text: str) -> bool | None:
    """Read the user's own line: a negation cue wins over any later agreement word."""
    normalized = _normalize(text)
    if normalized in _NEGATIVE:
        return False
    if any(cue in normalized for cue in ("不同意", "不行", "不要", "不对", "拒绝", "别")):
        return False
    if normalized in _AFFIRMATIVE:
        return True
    if any(cue in normalized for cue in ("同意", "可以", "好的", "没问题", "就这样")):
        return True
    return None


def _quote_covers(quotes: tuple[str, ...], fragment: Fragment) -> bool:
    text = _normalize(fragment.text)
    return any(_normalize(quote) in text for quote in quotes)


def _normalize(text: str) -> str:
    return "".join(text.split())


def _single_line(text: str) -> str:
    return " ".join(text.split())


def _first_user_line(event: RawEvent) -> str:
    for message in event.messages:
        if message.role == "user":
            return message.text.splitlines()[0].strip()[:_DESCRIPTION_LIMIT]
    return ""


def _day(event: RawEvent, timezone_name: str | None) -> str:
    tzinfo = ZoneInfo(timezone_name) if timezone_name else UTC
    return event.received_at.astimezone(tzinfo).date().isoformat()
