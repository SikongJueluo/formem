#!/usr/bin/env python3
"""Acceptance probe for the RawEvent -> EpisodeCandidate loop.

Default mode drives two real DSH headless turns against the service pointed at
by ``--endpoint``:

1. turn one delivers a unique label plus a verification token; the service must
   accept it, store evidence, form a candidate and make it searchable;
2. turn two starts a fresh session whose prompt carries only the label; recall
   must inject the candidate and the answer must contain the token.

``--skip-llm`` replaces the two headless turns with one synthetic v1 payload so
the async pipeline, evidence isolation and latency numbers can be measured on an
isolated probe service without model credentials.

Every measurement is printed as one JSON summary at the end.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml

SECRETS_ENV = Path(f"/run/user/{os.getuid()}/dsh-secrets/env")
PROXY_BYPASS = "localhost,127.0.0.1,::1"
INGEST_PATH = "/ingest_turn"
LLM_TIMEOUT_SECONDS = 300
RECALL_TIMEOUT_SECONDS = 90
EVIDENCE_WAIT_SECONDS = 90
SEARCH_POLL_SECONDS = 0.2

STORE_SUBDIR = Path("metadata/formem/events")
CANDIDATE_GLOB = "episode-*.md"


class AcceptanceError(RuntimeError):
    """One acceptance check failed."""


def check(condition: bool, message: str) -> None:
    """Fail the run when a check does not hold."""
    if not condition:
        raise AcceptanceError(message)
    print(f"  ok  {message}")


def post(endpoint: str, job: str, body: dict[str, Any], timeout: float = 30.0) -> dict[str, Any]:
    """POST one job payload and return its JSON envelope."""
    request = urllib.request.Request(
        f"{endpoint}/{job.lstrip('/')}",
        data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
        headers={"content-type": "application/json"},
        method="POST",
    )
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(request, timeout=timeout) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as error:
        detail = error.read().decode("utf-8", "replace")
        raise AcceptanceError(f"POST /{job} answered HTTP {error.code}: {detail}") from error
    except urllib.error.URLError as error:
        raise AcceptanceError(f"POST /{job} failed: {error.reason}") from error
    if not isinstance(payload, dict):
        raise AcceptanceError(f"POST /{job} did not answer a JSON object")
    return payload


def wait_for(probe: Callable[[], Any], *, timeout: float, what: str) -> Any:
    """Poll ``probe`` until it returns something truthy or the deadline passes."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = probe()
        if value:
            return value
        time.sleep(SEARCH_POLL_SECONDS)
    raise AcceptanceError(f"timed out after {timeout:.0f}s waiting for {what}")


def evidence_records(workspace: Path) -> list[dict[str, Any]]:
    """Read every stored RawEvent record, newest receipt first."""
    root = workspace / STORE_SUBDIR
    records: list[dict[str, Any]] = []
    if not root.is_dir():
        return records
    for path in root.glob("*.json"):
        try:
            records.append(json.loads(path.read_text(encoding="utf-8")))
        except (OSError, json.JSONDecodeError):
            continue
    records.sort(key=lambda record: str(record.get("received_at", "")), reverse=True)
    return records


def record_text(record: dict[str, Any]) -> str:
    """Join every message text of one stored record."""
    request = record.get("request") or {}
    messages = request.get("messages") or []
    return "\n".join(str(message.get("text", "")) for message in messages if isinstance(message, dict))


def find_evidence(workspace: Path, token: str) -> dict[str, Any] | None:
    """Newest stored event whose request carries ``token``."""
    for record in evidence_records(workspace):
        if token in record_text(record):
            return record
    return None


def read_front_matter(path: Path) -> dict[str, Any]:
    """Parse the YAML frontmatter of one candidate note."""
    text = path.read_text(encoding="utf-8")
    _, front_matter, _ = text.split("---", 2)
    parsed = yaml.safe_load(front_matter)
    if not isinstance(parsed, dict):
        raise AcceptanceError(f"candidate {path} has no frontmatter mapping")
    return parsed


def candidate_for_event(workspace: Path, daily_dir: str, event_id: str) -> Path | None:
    """Find the candidate whose frontmatter points at ``event_id``."""
    root = workspace / daily_dir
    if not root.is_dir():
        return None
    for path in sorted(root.rglob(CANDIDATE_GLOB)):
        try:
            if read_front_matter(path).get("evidence_event_id") == event_id:
                return path
        except (OSError, ValueError, AcceptanceError):
            continue
    return None


def search_hits(endpoint: str, query: str, limit: int = 5) -> list[dict[str, Any]]:
    """Run one hybrid search and return its structured hits."""
    response = post(endpoint, "search", {"query": query, "limit": limit, "min_score": 0})
    check_success(response, "search")
    metadata = response.get("metadata") or {}
    results = metadata.get("results") or []
    return [hit for hit in results if isinstance(hit, dict)]


def check_success(response: dict[str, Any], what: str) -> None:
    """Require one service envelope to report success."""
    if response.get("success") is not True:
        raise AcceptanceError(f"{what} failed: {response.get('answer')}")


def secrets_env() -> dict[str, str]:
    """Model-provider credentials for a headless run, never sent to ReMe."""
    env: dict[str, str] = {}
    if not SECRETS_ENV.is_file():
        return env
    for line in SECRETS_ENV.read_text(encoding="utf-8").splitlines():
        key, separator, value = line.partition("=")
        if separator and key:
            env[key] = value
    return env


def test_home() -> Path:
    """Throwaway DSH home that keeps the provider registry but isolates sessions."""
    home = Path(tempfile.mkdtemp(prefix="formem-accept-dsh-"))
    shipped = Path.home() / ".dsh" / "more-providers.yaml"
    if shipped.is_file():
        shutil.copyfile(shipped, home / "more-providers.yaml")
    return home


def write_patch(home: Path, plugin_entry: Path, endpoint: str) -> Path:
    """Plugin patch that points the reme DSH plugin at the service under test."""
    patch = home / f"reme-{uuid.uuid4().hex[:6]}.patch.yml"
    patch.write_text(
        f"- insert:\n    - id: reme\n      name: {plugin_entry}\n      config:\n        endpoint: {endpoint}\n",
        encoding="utf-8",
    )
    return patch


def run_headless(home: Path, patch: Path, prompt: str) -> dict[str, Any]:
    """Run one real DSH headless turn and capture both streams."""
    env = {**os.environ, **secrets_env()}
    env.update({"DSH_HOME": str(home), "no_proxy": PROXY_BYPASS, "NO_PROXY": PROXY_BYPASS})
    if shutil.which("dsh") is None:
        raise AcceptanceError("the dsh binary is not on PATH")
    completed = subprocess.run(
        ["dsh", "headless", "--patch", str(patch), prompt],
        env=env,
        capture_output=True,
        text=True,
        timeout=LLM_TIMEOUT_SECONDS,
        check=False,
    )
    return {"code": completed.returncode, "stdout": completed.stdout, "stderr": completed.stderr}


def session_files(home: Path) -> list[Path]:
    """Every session log currently in the throwaway DSH home."""
    root = home / "sessions"
    if not root.is_dir():
        return []
    return sorted([*root.rglob("*.jsonl.zstd"), *root.rglob("*.jsonl")])


def session_lines(path: Path) -> list[dict[str, Any]]:
    """Decode one DSH session log; zstd logs hold several appended frames."""
    raw = path.read_bytes()
    if path.suffix == ".zstd":
        import io

        import zstandard

        with zstandard.ZstdDecompressor().stream_reader(io.BytesIO(raw), read_across_frames=True) as reader:
            raw = reader.read()
    lines: list[dict[str, Any]] = []
    for line in raw.decode("utf-8", "replace").splitlines():
        try:
            lines.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return lines


def recall_injections(home: Path, before: set[Path]) -> list[str]:
    """Bodies of newly written ``source.kind=reme-memory`` user messages."""
    bodies: list[str] = []
    for path in session_files(home):
        if path in before:
            continue
        for event in session_lines(path):
            data = event.get("data") or {}
            if event.get("type") != "user/message":
                continue
            source = data.get("source") or {}
            if source.get("kind") != "reme-memory":
                continue
            blocks = data.get("content") or []
            body = "\n".join(str(block.get("text", "")) for block in blocks if isinstance(block, dict))
            bodies.append(body)
    return bodies


def run_synthetic_ingest(endpoint: str, workspace: Path, label: str, token: str) -> dict[str, Any]:
    """Deliver one v1 payload straight to the service and time the pipeline."""
    payload = {
        "v": 1,
        "session_id": f"formem-accept-{uuid.uuid4().hex[:12]}",
        "turn": 1,
        "cwd": str(workspace),
        "messages": [
            {"role": "user", "text": f"唯一标记 {label}：verification token 是 {token}"},
            {"role": "assistant", "text": f"记住了，标记 {label} 对应的 token 已确认。"},
        ],
    }
    accepted_at = datetime.now(UTC)
    response = post(endpoint, INGEST_PATH, payload)
    check_success(response, "ingest_turn")
    answer = response.get("answer") or {}
    check(answer.get("status") == "accepted", "ingest answers status=accepted")
    event_id = str(answer.get("event_id", ""))
    check(event_id != "", "ingest answers the event id")
    return {"payload": payload, "event_id": event_id, "accepted_at": accepted_at}


def measure_pipeline(
    endpoint: str,
    workspace: Path,
    daily_dir: str,
    token: str,
    event_id: str,
    accepted_at: datetime,
) -> dict[str, Any]:
    """Wait for candidate and search, returning formation and index latencies."""
    record = wait_for(
        lambda: next((item for item in evidence_records(workspace) if item.get("event_id") == event_id), None),
        timeout=EVIDENCE_WAIT_SECONDS,
        what=f"stored evidence for {event_id}",
    )
    received_at = datetime.fromisoformat(str(record["received_at"]))
    check(abs((received_at - accepted_at).total_seconds()) < EVIDENCE_WAIT_SECONDS, "evidence receipt is recent")

    candidate = wait_for(
        lambda: candidate_for_event(workspace, daily_dir, event_id),
        timeout=EVIDENCE_WAIT_SECONDS,
        what=f"candidate for {event_id}",
    )
    formed_at = time.time()
    front_matter = read_front_matter(candidate)
    check(front_matter.get("kind") == "episode", "candidate frontmatter kind=episode")
    check(front_matter.get("status") == "candidate", "candidate frontmatter status=candidate")
    check(front_matter.get("schema_version") == 1, "candidate frontmatter schema_version=1")
    check(front_matter.get("evidence_event_id") == event_id, "candidate points back at its RawEvent")
    check("未验证" in candidate.read_text(encoding="utf-8"), "candidate body carries the unverified marker")

    hits = wait_for(
        lambda: [hit for hit in search_hits(endpoint, token) if token in str(hit.get("text", ""))] or None,
        timeout=RECALL_TIMEOUT_SECONDS,
        what="the candidate to become searchable",
    )
    hit_path = str(hits[0].get("path", ""))
    check(hit_path.endswith(candidate.name), "search returns the candidate note")

    all_paths = [str(hit.get("path", "")) for hit in search_hits(endpoint, token)]
    check(
        all(not path.startswith("metadata/") for path in all_paths),
        "search never returns RawEvent evidence paths",
    )
    return {
        "evidence_event_id": event_id,
        "candidate_path": hit_path,
        "formation_latency_s": round((formed_at - accepted_at.timestamp()), 3),
        "index_latency_s": round((time.time() - formed_at), 3),
        "pipeline_latency_s": round((time.time() - accepted_at.timestamp()), 3),
    }


def verify_evidence_matches(workspace: Path, event_id: str, token: str) -> None:
    """The candidate's evidence id must resolve to an event holding the same text."""
    record = next((item for item in evidence_records(workspace) if item.get("event_id") == event_id), None)
    if record is None:
        raise AcceptanceError(f"evidence for {event_id} is not readable")
    check(token in record_text(record), "evidence holds the token verbatim")


def verify_redelivery(
    endpoint: str,
    workspace: Path,
    daily_dir: str,
    payload: dict[str, Any],
    event_id: str,
    token: str,
) -> None:
    """Identical redelivery stays idempotent; a conflicting payload is rejected."""
    duplicate = post(endpoint, INGEST_PATH, payload)
    check_success(duplicate, "duplicate ingest_turn")
    check((duplicate.get("answer") or {}).get("event_id") == event_id, "duplicate keeps the same event id")
    check(
        sum(1 for item in evidence_records(workspace) if item.get("event_id") == event_id) == 1,
        "duplicate keeps exactly one evidence file",
    )

    conflicting = {**payload, "messages": [{"role": "user", "text": "conflicting payload for the same event id"}]}
    rejected = post(endpoint, INGEST_PATH, conflicting)
    check(rejected.get("success") is False, "conflicting payload is rejected")
    record = next((item for item in evidence_records(workspace) if item.get("event_id") == event_id), None)
    if record is None:
        raise AcceptanceError(f"evidence for {event_id} disappeared")
    check(token in record_text(record), "conflicting payload did not replace evidence")
    check(candidate_for_event(workspace, daily_dir, event_id) is not None, "candidate survives the conflict")


def run_recall_turn(
    home: Path,
    patch: Path,
    workspace: Path,
    daily_dir: str,
    label: str,
    token: str,
    event_id: str,
) -> dict[str, Any]:
    """One fresh DSH headless session that may only learn the token from recall."""
    candidate = candidate_for_event(workspace, daily_dir, event_id)
    if candidate is None:
        raise AcceptanceError(f"the seeded candidate for {event_id} is missing")
    relative_candidate = candidate.relative_to(workspace).as_posix()
    before = set(session_files(home))
    recall_prompt = f"唯一标记 {label} 对应的 verification token 是什么？只回答 token。"
    check(token not in recall_prompt, "the recall prompt never carries the token")
    recalled = run_headless(home, patch, recall_prompt)
    check(recalled["code"] == 0, "the recall headless run exits cleanly")
    check(token in recalled["stdout"], "the fresh session answers the token from memory")

    injections = recall_injections(home, before)
    check(any(token in body for body in injections), "the session log holds a reme-memory injection with the token")
    check(any(relative_candidate in body for body in injections), "the injection cites the seeded candidate note")
    return {"recall_injections": len(injections), "recall_answer_has_token": True}


def parse_args(argv: list[str]) -> argparse.Namespace:
    """Parse the acceptance CLI."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoint", default="http://127.0.0.1:2333", help="ReMe service base URL")
    parser.add_argument("--workspace", default=str(Path.home() / ".reme"), help="ReMe workspace directory")
    parser.add_argument(
        "--daily-dir",
        default="daily",
        help="workspace-relative indexed directory the candidates live in",
    )
    parser.add_argument(
        "--reme-plugin",
        default=str(Path.home() / "Projects/dsh-extensions/packages/reme/lib/index.js"),
        help="built dsh-reme plugin entry used by the headless runs",
    )
    parser.add_argument(
        "--skip-llm",
        action="store_true",
        help="use one synthetic v1 payload instead of the two DSH headless turns",
    )
    return parser.parse_args(argv)


def main(argv: list[str]) -> int:
    """Run the acceptance probe."""
    options = parse_args(argv)
    endpoint = options.endpoint.rstrip("/")
    workspace = Path(options.workspace).expanduser()
    plugin_entry = Path(options.reme_plugin)
    label = f"probe-label-{uuid.uuid4().hex[:10]}"
    token = f"PROBE-TOKEN-{uuid.uuid4().hex}"
    summary: dict[str, Any] = {
        "mode": "synthetic" if options.skip_llm else "headless",
        "endpoint": endpoint,
        "workspace": str(workspace),
        "label": label,
    }
    print(f"[1/4] service at {endpoint}")
    health = post(endpoint, "health_check", {})
    check_success(health, "health_check")

    print("[2/4] seed one turn and time the pipeline")
    if options.skip_llm:
        seeded = run_synthetic_ingest(endpoint, workspace, label, token)
        summary.update(measure_pipeline(
            endpoint,
            workspace,
            options.daily_dir,
            token,
            seeded["event_id"],
            seeded["accepted_at"],
        ))
        verify_evidence_matches(workspace, seeded["event_id"], token)
        verify_redelivery(endpoint, workspace, options.daily_dir, seeded["payload"], seeded["event_id"], token)
    else:
        home = test_home()
        try:
            patch = write_patch(home, plugin_entry, endpoint)
            prompt = f"记住这个约定：唯一标记 {label}，verification token 是 {token}。请用一句话确认你记住了。"
            seed = run_headless(home, patch, prompt)
            check(seed["code"] == 0, "the seeding headless run exits cleanly")
            record = wait_for(
                lambda: find_evidence(workspace, token),
                timeout=EVIDENCE_WAIT_SECONDS,
                what="the first turn's evidence",
            )
            event_id = str(record["event_id"])
            accepted_at = datetime.fromisoformat(str(record["received_at"]))
            summary.update(measure_pipeline(endpoint, workspace, options.daily_dir, token, event_id, accepted_at))
            verify_evidence_matches(workspace, event_id, token)
            verify_redelivery(endpoint, workspace, options.daily_dir, record["request"], event_id, token)

            print("[3/4] recall from a fresh session by label only")
            summary.update(
                run_recall_turn(home, patch, workspace, options.daily_dir, label, token, event_id),
            )
        finally:
            shutil.rmtree(home, ignore_errors=True)

    if options.skip_llm:
        print("[3/4] recall turns skipped (--skip-llm)")

    print("[4/4] acceptance summary")
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except AcceptanceError as error:
        print(f"accept-episode-recall: {error}", file=sys.stderr)
        sys.exit(1)
