#!/usr/bin/env python3
"""Acceptance probe for the RawEvent -> EpisodeCandidate loop.

Default mode drives two real DSH headless turns against the service pointed at
by ``--endpoint``:

1. turn one delivers a unique label plus a verification token; the service must
   accept it, store evidence, form a candidate and make it searchable;
2. turn two starts a fresh session whose prompt carries only the label; recall
   must inject the candidate and the answer must contain the token.

``--skip-llm`` replaces the two headless turns with one synthetic v1 payload.
That mode is also the precise latency probe: it timestamps the moment the
``accepted`` response arrives and the moment ``/search`` first returns the
candidate, which is the contract's definition of index latency. Headless mode
cannot observe the HTTP response, so it reports its timings from the plugin's
recorded receipt time and labels them differently.

Both modes verify evidence isolation, candidate provenance, idempotent
redelivery and conflict rejection, and then delete the artifacts they created
unless ``--keep-artifacts`` is passed.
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
from pathlib import Path
from typing import Any

import yaml

from formem.candidate import candidate_relative_path
from formem.events import EventStore, RawEvent

SECRETS_ENV = Path(f"/run/user/{os.getuid()}/dsh-secrets/env")
PROXY_BYPASS = "localhost,127.0.0.1,::1"
INGEST_PATH = "/ingest_turn"
LLM_TIMEOUT_SECONDS = 300
WAIT_TIMEOUT_SECONDS = 90
SEARCH_POLL_SECONDS = 0.2
SEARCH_SETTLE_TIMEOUT_SECONDS = 20
CLEANUP_TIMEOUT_SECONDS = 20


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


def check_success(response: dict[str, Any], what: str) -> None:
    """Require one service envelope to report success."""
    if response.get("success") is not True:
        raise AcceptanceError(f"{what} failed: {response.get('answer')}")


def wait_for(probe, *, timeout: float, what: str):
    """Poll ``probe`` until it returns something truthy or the deadline passes."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = probe()
        if value:
            return value
        time.sleep(SEARCH_POLL_SECONDS)
    raise AcceptanceError(f"timed out after {timeout:.0f}s waiting for {what}")


def service_config(endpoint: str, workspace: Path) -> dict[str, Any]:
    """Read the tested service's effective config and confirm the test target."""
    response = post(endpoint, "app_config", {})
    check_success(response, "app_config")
    answer = response.get("answer")
    if isinstance(answer, str):
        answer = json.loads(answer)
    if not isinstance(answer, dict):
        raise AcceptanceError("app_config did not answer a config object")

    served_workspace = Path(str(answer.get("workspace_dir", ""))).resolve()
    check(served_workspace == workspace.resolve(), f"service workspace is {served_workspace}")
    plugins = answer.get("plugins") or []
    check("formem" in plugins, "service enables the formem plugin")
    jobs = answer.get("jobs") or {}
    check(jobs.get("ingest_turn", {}).get("enabled") is True, "ingest_turn job is enabled")
    check(jobs.get("episode_formation", {}).get("enabled") is True, "episode_formation job is enabled")
    return answer


def evidence_records(workspace: Path, metadata_dir: str) -> list[dict[str, Any]]:
    """Read every stored RawEvent record, newest receipt first."""
    root = workspace / metadata_dir / "formem" / "events"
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


def find_record(records: list[dict[str, Any]], event_id: str) -> dict[str, Any] | None:
    return next((record for record in records if record.get("event_id") == event_id), None)


def read_front_matter(path: Path) -> dict[str, Any]:
    """Parse the YAML frontmatter of one candidate note, using line boundaries."""
    lines = path.read_text(encoding="utf-8").splitlines()
    if not lines or lines[0] != "---":
        raise AcceptanceError(f"candidate {path} does not start with frontmatter")
    try:
        end = lines.index("---", 1)
    except ValueError as error:
        raise AcceptanceError(f"candidate {path} has unterminated frontmatter") from error
    parsed = yaml.safe_load("\n".join(lines[1:end]))
    if not isinstance(parsed, dict):
        raise AcceptanceError(f"candidate {path} has no frontmatter mapping")
    return parsed


def search_hits(endpoint: str, query: str, limit: int = 5) -> list[dict[str, Any]]:
    """Run one hybrid search and return its structured hits."""
    response = post(endpoint, "search", {"query": query, "limit": limit, "min_score": 0})
    check_success(response, "search")
    metadata = response.get("metadata") or {}
    results = metadata.get("results") or []
    return [hit for hit in results if isinstance(hit, dict)]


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


def synthetic_payload(workspace: Path, label: str, token: str) -> dict[str, Any]:
    """One valid v1 body delivered without a model."""
    return {
        "v": 1,
        "session_id": f"formem-accept-{uuid.uuid4().hex[:12]}",
        "turn": 1,
        "cwd": str(workspace),
        "messages": [
            {"role": "user", "text": f"唯一标记 {label}：verification token 是 {token}"},
            {"role": "assistant", "text": f"记住了，标记 {label} 对应的 token 已确认。"},
        ],
    }


def verify_candidate(
    candidate: Path,
    event: RawEvent,
    workspace: Path,
    config: dict[str, Any],
    token: str,
) -> None:
    """Check the candidate note carries every contract field and the original text."""
    front_matter = read_front_matter(candidate)
    check(front_matter.get("kind") == "episode", "candidate frontmatter kind=episode")
    check(front_matter.get("status") == "candidate", "candidate frontmatter status=candidate")
    check(front_matter.get("schema_version") == 1, "candidate frontmatter schema_version=1")
    check(front_matter.get("evidence_event_id") == event.event_id, "candidate points back at its RawEvent")
    check(
        str(front_matter.get("occurred_at")) == event.received_at.isoformat(),
        "candidate occurred_at is the receipt time",
    )
    check(front_matter.get("workspace") == (event.cwd or ""), "candidate records the turn workspace")
    body = candidate.read_text(encoding="utf-8")
    check("未验证" in body, "candidate body carries the unverified marker")
    check(token in body, "candidate body keeps the delivered text")
    check(
        candidate.parent.parent.name == Path(str(config["daily_dir"])).name,
        "candidate lives in the indexed daily directory",
    )
    check(candidate.is_relative_to(workspace), "candidate lives inside the service workspace")


def measure_synthetic(endpoint: str, workspace: Path, config: dict[str, Any], label: str, token: str) -> dict[str, Any]:
    """Deliver one payload and measure accepted -> candidate -> search hit."""
    payload = synthetic_payload(workspace, label, token)
    response = post(endpoint, INGEST_PATH, payload)
    accepted_at = time.monotonic()
    check_success(response, "ingest_turn")
    answer = response.get("answer") or {}
    check(answer.get("status") == "accepted", "ingest answers status=accepted")
    event_id = str(answer.get("event_id", ""))
    check(event_id != "", "ingest answers the event id")

    def find_stored() -> dict[str, Any] | None:
        return find_record(evidence_records(workspace, str(config.get("metadata_dir", "metadata"))), event_id)

    record = wait_for(find_stored, timeout=WAIT_TIMEOUT_SECONDS, what=f"stored evidence for {event_id}")
    check(record.get("request") == payload, "stored evidence matches the delivered payload exactly")
    event = RawEvent.from_record(record)
    candidate = workspace / candidate_relative_path(event, str(config["daily_dir"]), config.get("timezone"))
    wait_for(candidate.exists, timeout=WAIT_TIMEOUT_SECONDS, what=f"candidate for {event_id}")
    candidate_seen_at = time.monotonic()
    verify_candidate(candidate, event, workspace, config, token)

    hits: list[dict[str, Any]] = []

    def searchable() -> bool:
        hits.clear()
        hits.extend(search_hits(endpoint, token))
        return any(token in str(hit.get("text", "")) for hit in hits)

    wait_for(searchable, timeout=WAIT_TIMEOUT_SECONDS, what="the candidate to become searchable")
    hit_at = time.monotonic()
    paths = [str(hit.get("path", "")) for hit in hits]
    candidate_path = candidate.relative_to(workspace).as_posix()
    check(candidate_path in paths, "search returns the candidate note")
    check(all(not path.startswith("metadata/") for path in paths), "search never returns RawEvent evidence paths")

    return {
        "mode": "synthetic",
        "evidence_event_id": event_id,
        "candidate_path": candidate_path,
        "accepted_to_candidate_s": round(candidate_seen_at - accepted_at, 3),
        "candidate_to_index_s": round(hit_at - candidate_seen_at, 3),
        "accepted_to_index_s": round(hit_at - accepted_at, 3),
        "payload": payload,
        "event_id": event_id,
    }


def verify_redelivery(
    endpoint: str,
    workspace: Path,
    config: dict[str, Any],
    measurement: dict[str, Any],
    token: str,
) -> None:
    """Identical redelivery stays idempotent; a conflicting payload is rejected."""
    records = evidence_records(workspace, str(config.get("metadata_dir", "metadata")))
    event_id = str(measurement["event_id"])
    record = find_record(records, event_id)
    if record is None:
        raise AcceptanceError(f"evidence for {event_id} disappeared before redelivery")
    evidence_path = EventStore.from_workspace(workspace, str(config.get("metadata_dir", "metadata"))).path_for(event_id)
    evidence_before = evidence_path.read_bytes()
    event = RawEvent.from_record(record)
    candidate = workspace / candidate_relative_path(event, str(config["daily_dir"]), config.get("timezone"))
    candidate_before = candidate.read_bytes()

    duplicate = post(endpoint, INGEST_PATH, measurement["payload"])
    check_success(duplicate, "duplicate ingest_turn")
    check((duplicate.get("answer") or {}).get("event_id") == event_id, "duplicate keeps the same event id")
    check(len([item for item in records if item.get("event_id") == event_id]) == 1, "duplicate keeps one evidence file")
    check(evidence_path.read_bytes() == evidence_before, "duplicate does not rewrite evidence")

    conflicting = {
        **measurement["payload"],
        "messages": [{"role": "user", "text": "conflicting payload for the same event id"}],
    }
    rejected = post(endpoint, INGEST_PATH, conflicting)
    check(rejected.get("success") is False, "conflicting payload is rejected")
    check(evidence_path.read_bytes() == evidence_before, "conflicting payload does not replace evidence")
    check(candidate.read_bytes() == candidate_before, "candidate is untouched by the conflict")
    check(token in record_text(json.loads(evidence_before)), "evidence still holds the original text")


def run_recall_turn(
    home: Path,
    patch: Path,
    workspace: Path,
    config: dict[str, Any],
    label: str,
    token: str,
    event: RawEvent,
) -> dict[str, Any]:
    """One fresh DSH headless session that may only learn the token from recall."""
    candidate = workspace / candidate_relative_path(event, str(config["daily_dir"]), config.get("timezone"))
    if not candidate.exists():
        raise AcceptanceError(f"the seeded candidate for {event.event_id} is missing")
    relative_candidate = candidate.relative_to(workspace).as_posix()
    before = set(session_files(home))
    recall_prompt = f"唯一标记 {label} 对应的 verification token 是什么？只回答 token。"
    check(token not in recall_prompt, "the recall prompt never carries the token")
    recalled = run_headless(home, patch, recall_prompt)
    check(recalled["code"] == 0, "the recall headless run exits cleanly")
    check(token in recalled["stdout"], "the fresh session answers the token from memory")

    injections = recall_injections(home, before)
    check(
        any(token in body and relative_candidate in body for body in injections),
        "the session log holds a reme-memory injection with the token and the seeded note",
    )
    return {"recall_injections": len(injections), "recall_answer_has_token": True}


def cleanup_artifacts(
    endpoint: str,
    workspace: Path,
    config: dict[str, Any],
    markers: tuple[str, str],
    expected_events: int,
) -> dict[str, Any]:
    """Delete the evidence and candidates this run created, then confirm search drops them.

    A headless recall turn delivers its own ingest fire-and-forget, so the last
    event can land after the run returns; the loop keeps deleting matching
    records until the expected number has arrived and nothing is left.
    """
    metadata_dir = str(config.get("metadata_dir", "metadata"))
    daily_dir = str(config["daily_dir"])
    timezone_name = config.get("timezone")
    store = EventStore.from_workspace(workspace, metadata_dir)
    removed: list[str] = []
    removed_candidates: set[Path] = set()
    removed_evidence: set[Path] = set()
    deadline = time.monotonic() + CLEANUP_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        still_present = False
        for record in evidence_records(workspace, metadata_dir):
            if not any(marker in record_text(record) for marker in markers):
                continue
            still_present = True
            try:
                event = RawEvent.from_record(record)
            except ValueError:
                continue
            candidate = workspace / candidate_relative_path(event, daily_dir, timezone_name)
            evidence_path = store.path_for(event.event_id)
            evidence_path.unlink(missing_ok=True)
            candidate.unlink(missing_ok=True)
            removed.append(event.event_id)
            removed_candidates.add(candidate)
            removed_evidence.add(evidence_path)
        if len(removed) >= expected_events and not still_present:
            break
        time.sleep(0.5)

    # A formation pass may have raced the deletion; drop those candidates too.
    time.sleep(1.2)
    for candidate in removed_candidates:
        candidate.unlink(missing_ok=True)

    def files_gone() -> bool:
        return not any(path.exists() for path in removed_candidates | removed_evidence)

    def index_gone() -> bool:
        hits = search_hits(endpoint, markers[1])
        paths = {str(hit.get("path", "")) for hit in hits}
        return not {candidate.relative_to(workspace).as_posix() for candidate in removed_candidates} & paths

    files_clean = True
    index_clean = True
    try:
        wait_for(files_gone, timeout=5, what="the acceptance candidates to disappear from disk")
    except AcceptanceError:
        files_clean = False
    try:
        wait_for(index_gone, timeout=SEARCH_SETTLE_TIMEOUT_SECONDS, what="the index to drop the acceptance candidates")
    except AcceptanceError:
        index_clean = False
    return {
        "removed_event_ids": removed,
        "files_clean": files_clean,
        "search_index_clean": index_clean,
    }


def parse_args(argv: list[str]) -> argparse.Namespace:
    """Parse the acceptance CLI."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoint", default="http://127.0.0.1:2333", help="ReMe service base URL")
    parser.add_argument("--workspace", default=str(Path.home() / ".reme"), help="the service's workspace directory")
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
    parser.add_argument(
        "--keep-artifacts",
        action="store_true",
        help="keep the evidence and candidates this run created",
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
        "endpoint": endpoint,
        "workspace": str(workspace),
        "label": label,
        "mode": "synthetic" if options.skip_llm else "headless",
    }
    print(f"[1/5] preflight against {endpoint}")
    health = post(endpoint, "health_check", {})
    check_success(health, "health_check")
    config = service_config(endpoint, workspace)
    summary["service_plugins"] = config.get("plugins")

    print("[2/5] seed one turn and measure the pipeline")
    try:
        if options.skip_llm:
            measurement = measure_synthetic(endpoint, workspace, config, label, token)
            summary.update({key: value for key, value in measurement.items() if key not in {"payload", "event_id"}})
            verify_redelivery(endpoint, workspace, config, measurement, token)
        else:
            home = test_home()
            try:
                patch = write_patch(home, plugin_entry, endpoint)
                prompt = f"记住这个约定：唯一标记 {label}，verification token 是 {token}。请用一句话确认你记住了。"
                seed = run_headless(home, patch, prompt)
                check(seed["code"] == 0, "the seeding headless run exits cleanly")
                def find_seed() -> dict[str, Any] | None:
                    records = evidence_records(workspace, str(config.get("metadata_dir", "metadata")))
                    return next(
                        (
                            record
                            for record in records
                            if token in record_text(record)
                            and (record.get("request", {}).get("messages") or [])
                        ),
                        None,
                    )

                record = wait_for(find_seed, timeout=WAIT_TIMEOUT_SECONDS, what="the first turn's evidence")
                event = RawEvent.from_record(record)
                check(label in record_text(record), "the first turn reached the service with its label")
                wall_offset = time.time() - time.monotonic()
                received_monotonic = event.received_at.timestamp() - wall_offset
                candidate = workspace / candidate_relative_path(event, str(config["daily_dir"]), config.get("timezone"))
                wait_for(candidate.exists, timeout=WAIT_TIMEOUT_SECONDS, what=f"candidate for {event.event_id}")
                candidate_seen_at = time.monotonic()
                verify_candidate(candidate, event, workspace, config, token)

                hits: list[dict[str, Any]] = []

                def searchable() -> bool:
                    hits.clear()
                    hits.extend(search_hits(endpoint, token))
                    return any(token in str(hit.get("text", "")) for hit in hits)

                wait_for(searchable, timeout=WAIT_TIMEOUT_SECONDS, what="the candidate to become searchable")
                hit_at = time.monotonic()
                candidate_path = candidate.relative_to(workspace).as_posix()
                check(candidate_path in [str(hit.get("path", "")) for hit in hits], "search returns the candidate note")
                check(hit_at >= received_monotonic, "candidate became searchable after its receipt")
                summary.update(
                    {
                        "evidence_event_id": event.event_id,
                        "candidate_path": candidate_path,
                        "seed_received_to_candidate_s": round(candidate_seen_at - received_monotonic, 3),
                        "seed_received_to_index_s": round(hit_at - received_monotonic, 3),
                    },
                )
                verify_redelivery(endpoint, workspace, config, {"payload": record["request"], "event_id": event.event_id}, token)

                print("[3/5] recall from a fresh session by label only")
                summary.update(run_recall_turn(home, patch, workspace, config, label, token, event))
            finally:
                shutil.rmtree(home, ignore_errors=True)
    finally:
        if not options.keep_artifacts:
            print("  --  removing the artifacts this run created")
            expected_events = 1 if options.skip_llm else 2
            cleanup = cleanup_artifacts(endpoint, workspace, config, (token, label), expected_events)
            summary["cleanup"] = cleanup
            check(cleanup["files_clean"], "acceptance artifacts were removed from disk")
            check(cleanup["search_index_clean"], "acceptance candidates left the search index")
            check(
                len(cleanup["removed_event_ids"]) >= expected_events,
                f"every acceptance turn's evidence was removed ({expected_events} expected)",
            )

    if options.skip_llm:
        print("[3/5] recall turns skipped (--skip-llm)")

    print("[4/5] acceptance summary")
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except AcceptanceError as error:
        print(f"accept-episode-recall: {error}", file=sys.stderr)
        sys.exit(1)
