"""Tests for real discovery through the ``reme.plugins`` entry point contract."""

from __future__ import annotations

from reme.enumeration import ComponentEnum
from reme.plugin import PluginManager, resolve_plugin_runtime

from formem.jobs import EpisodeFormationJob, IngestTurnJob
from formem.observer import ObserverFormationJob
from formem.observer_api import (
    ObserverHistoryConfirmJob,
    ObserverHistoryPreviewJob,
    ObserverHistoryStatusJob,
    ObserverStatusJob,
    ObserverUsageJob,
)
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
        "observer_formation": ObserverFormationJob,
        "search_scope": SearchScopeStep,
        "observer_status": ObserverStatusJob,
        "observer_usage": ObserverUsageJob,
        "observer_history_preview": ObserverHistoryPreviewJob,
        "observer_history_confirm": ObserverHistoryConfirmJob,
        "observer_history_status": ObserverHistoryStatusJob,
    }


def test_plugin_registers_the_jobs_and_their_defaults() -> None:
    runtime = resolve_plugin_runtime({"plugins": ["formem"]})

    assert runtime.registry.get(ComponentEnum.JOB, "ingest_turn") is IngestTurnJob
    assert runtime.registry.get(ComponentEnum.JOB, "episode_formation") is EpisodeFormationJob
    assert runtime.registry.get(ComponentEnum.JOB, "observer_formation") is ObserverFormationJob
    assert runtime.registry.get(ComponentEnum.STEP, "search_scope") is SearchScopeStep
    jobs = runtime.config["jobs"]
    assert jobs["ingest_turn"]["backend"] == "ingest_turn"
    assert jobs["ingest_turn"]["enabled"] is True
    assert jobs["ingest_turn"]["enable_serve"] is True
    assert jobs["ingest_trace"]["enabled"] is True
    assert jobs["episode_formation"]["backend"] == "episode_formation"
    assert jobs["episode_formation"]["enabled"] is True
    assert jobs["observer_formation"]["enabled"] is False
    assert jobs["observer_formation"]["max_events"] == 6
    assert jobs["observer_status"]["enable_serve"] is True
    assert jobs["observer_usage"]["enable_serve"] is True


def test_an_old_configuration_keeps_the_observer_silent() -> None:
    runtime = resolve_plugin_runtime({"plugins": ["formem"]})

    assert runtime.config["jobs"]["observer_formation"]["enabled"] is False
    assert "observer" not in ((runtime.config.get("components") or {}).get("as_llm") or {})


def test_user_config_overrides_plugin_defaults() -> None:
    runtime = resolve_plugin_runtime(
        {
            "plugins": ["formem"],
            "jobs": {
                "ingest_turn": {"enabled": False},
                "observer_formation": {"enabled": True, "max_events": 3},
            },
        },
    )

    job = runtime.config["jobs"]["ingest_turn"]
    assert job["enabled"] is False
    assert job["backend"] == "ingest_turn"
    observer = runtime.config["jobs"]["observer_formation"]
    assert observer["enabled"] is True
    assert observer["max_events"] == 3
