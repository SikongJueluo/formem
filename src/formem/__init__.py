"""formem — evidence-first memory intelligence for ReMe.

Registered through the ``reme.plugins`` entry point declared in ``plugin.yaml``.
The plugin accepts the DSH v1 ``/ingest_turn`` payload, stores each turn as an
immutable RawEvent outside the search index, and forms at most one searchable
EpisodeCandidate Markdown per received event.
"""
