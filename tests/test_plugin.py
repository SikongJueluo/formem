"""Tests for real discovery through the ``reme.plugins`` entry point contract."""

from __future__ import annotations

from reme.enumeration import ComponentEnum
from reme.plugin import PluginManager, resolve_plugin_runtime

from formem.jobs import EpisodeFormationJob, IngestTurnJob
from formem.steps import SearchScopeStep
from formem.trace_job import IngestTraceJob


def test_formem_is_discovered_as_a_reme_plugin() -> None:
    manager = PluginManager.discover(["formem"])

    assert [plugin.name for plugin in manager.plugins] == ["formem"]
    backends = {backend.name: backend.implementation for backend in manager.plugins[0].backends}
    assert backends == {
        "ingest_turn": IngestTurnJob,
        "ingest_trace": IngestTraceJob,
        "episode_formation": EpisodeFormationJob,
        "search_scope": SearchScopeStep,
    }


def test_plugin_registers_the_jobs_and_their_defaults() -> None:
    runtime = resolve_plugin_runtime({"plugins": ["formem"]})

    assert runtime.registry.get(ComponentEnum.JOB, "ingest_turn") is IngestTurnJob
    assert runtime.registry.get(ComponentEnum.JOB, "episode_formation") is EpisodeFormationJob
    assert runtime.registry.get(ComponentEnum.STEP, "search_scope") is SearchScopeStep
    jobs = runtime.config["jobs"]
    assert jobs["ingest_turn"]["backend"] == "ingest_turn"
    assert jobs["ingest_turn"]["enabled"] is True
    assert jobs["ingest_turn"]["enable_serve"] is True
    assert jobs["ingest_trace"]["enabled"] is True
    assert jobs["episode_formation"]["backend"] == "episode_formation"
    assert jobs["episode_formation"]["enabled"] is True


def test_user_config_overrides_plugin_defaults() -> None:
    runtime = resolve_plugin_runtime(
        {"plugins": ["formem"], "jobs": {"ingest_turn": {"enabled": False}}},
    )

    job = runtime.config["jobs"]["ingest_turn"]
    assert job["enabled"] is False
    assert job["backend"] == "ingest_turn"
