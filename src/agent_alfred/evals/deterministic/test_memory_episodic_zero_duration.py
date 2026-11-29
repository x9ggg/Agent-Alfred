"""Zero-duration episodes stay searchable without breaking half-open ranges."""

import sqlite3
from datetime import UTC, datetime, timedelta

from agent_alfred.evals.deterministic.test_memory_stores import NOW, fingerprint
from agent_alfred.memory.episodic import SQLiteEpisodicStore
from agent_alfred.memory.types import EpisodeQuery, ManualOrigin
from agent_alfred.schema import migrate


def test_zero_duration_episode_is_searchable_by_text_and_unbounded_query():
    with sqlite3.connect(":memory:") as conn:
        migrate(conn)
        store = SQLiteEpisodicStore(conn, fingerprint=fingerprint, clock=lambda: NOW)
        conn.execute("BEGIN")
        zero_id = store.save("zero duration launch", NOW, NOW, ManualOrigin("web"))
        zh_id = store.save("昨天骑车去湖边", NOW, NOW, ManualOrigin("web"))
        conn.commit()

        text_hits = store.search(EpisodeQuery(text="launch"))
        assert [hit.record.id for hit in text_hits] == [zero_id]

        unbounded_hits = store.search(EpisodeQuery())
        assert {hit.record.id for hit in unbounded_hits} == {zero_id, zh_id}

        zh_hits = store.search(EpisodeQuery(text="骑车路线"))
        assert [hit.record.id for hit in zh_hits] == [zh_id]
        assert zh_hits[0].relevance == "han-bigram-fallback-v1"

        # Half-open time window queries keep empty-interval intersection semantics.
        window = EpisodeQuery(since=NOW, until=NOW + timedelta(hours=1))
        assert store.search(window) == ()
        assert store.search(EpisodeQuery(since=datetime(2026, 9, 9, tzinfo=UTC))) == ()
