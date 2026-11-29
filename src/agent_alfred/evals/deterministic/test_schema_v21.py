"""v21 backfills known provenance for existing consolidation-batch memories."""

import sqlite3

from agent_alfred import schema


def test_v21_backfills_consolidation_provenance_and_preserves_other_states(monkeypatch):
    conn = sqlite3.connect(":memory:")
    registry = schema.MIGRATIONS
    with monkeypatch.context() as patch:
        patch.setattr(schema, "MIGRATIONS", registry[:20])
        schema.migrate(conn)
    conn.executemany(
        "INSERT INTO memory_source_evidence VALUES (?,?,?,?,?)",
        [
            ("semantic", "fact-missing-prov", 1, "consolidation-batch:b1", '["r1"]'),
            ("episodic", "ep-missing-prov", 1, "consolidation-batch:b1", '["r1"]'),
            ("semantic", "fact-known-none", 2, "consolidation-batch:b2", '["r2"]'),
            ("semantic", "fact-unknown", 1, "consolidation-batch:b3", '["r3"]'),
            ("semantic", "fact-command", 1, "command:op-1", '["r4"]'),
        ],
    )
    conn.executemany(
        "INSERT INTO memory_provenance VALUES (?,?,?,?)",
        [
            ("semantic", "fact-known-none", 2, "known_none"),
            ("semantic", "fact-unknown", 1, "unknown"),
            ("semantic", "fact-manual-only", 1, "known_none"),
            ("semantic", "fact-command", 1, "known_none"),
        ],
    )
    conn.commit()
    before_provenance = conn.execute(
        "SELECT kind, memory_id, record_version, state FROM memory_provenance "
        "ORDER BY kind, memory_id, record_version"
    ).fetchall()

    conn.execute("BEGIN")
    schema.migrate(conn)
    rows = {
        (kind, memory_id, version): state
        for kind, memory_id, version, state in conn.execute(
            "SELECT kind, memory_id, record_version, state FROM memory_provenance"
        )
    }
    assert rows[("semantic", "fact-missing-prov", 1)] == "known"
    assert rows[("episodic", "ep-missing-prov", 1)] == "known"
    assert rows[("semantic", "fact-known-none", 2)] == "known"
    # Existing 'unknown' rows and non-consolidation 'known_none' rows stay untouched.
    assert rows[("semantic", "fact-unknown", 1)] == "unknown"
    assert rows[("semantic", "fact-manual-only", 1)] == "known_none"
    assert rows[("semantic", "fact-command", 1)] == "known_none"

    conn.rollback()
    assert conn.execute(
        "SELECT max(version) FROM schema_migrations"
    ).fetchone() == (20,)
    assert (
        conn.execute(
            "SELECT kind, memory_id, record_version, state FROM memory_provenance "
            "ORDER BY kind, memory_id, record_version"
        ).fetchall()
        == before_provenance
    )

    schema.migrate(conn)
    conn.commit()
    schema.migrate(conn)
    assert conn.execute("SELECT max(version) FROM schema_migrations").fetchone() == (
        21,
    )
    assert conn.execute("SELECT count(*) FROM schema_migrations").fetchone() == (21,)
    conn.close()


def test_v21_migrated_consolidated_memory_deletes_cleanly_without_unresolved(
    monkeypatch,
):
    import threading
    from datetime import datetime, timezone

    from agent_alfred.memory.audit import AuditKey
    from agent_alfred.memory.commands import CommandContext, MemoryCommandService
    from agent_alfred.memory.types import ConsolidationOrigin, ManualOrigin
    from agent_alfred.runtime.recording import RecordingStore

    now = datetime(2026, 10, 26, 12, tzinfo=timezone.utc)
    conn = sqlite3.connect(":memory:")
    registry = schema.MIGRATIONS
    with monkeypatch.context() as patch:
        patch.setattr(schema, "MIGRATIONS", registry[:20])
        schema.migrate(conn)

    # Simulate a pre-v21 database where consolidation wrote a fact and source
    # evidence without inserting into memory_provenance.
    memory = MemoryCommandService(
        recording_store=RecordingStore(conn, threading.Lock()),
        audit_key=AuditKey("test", b"x" * 32),
        clock=lambda: now,
    )
    ctx = CommandContext(ManualOrigin("web"), "web")
    assert "error" not in memory.forgetting.register_group(
        "r-legacy",
        kind="run",
        container_id="s-legacy",
        evidence="complete",
        evidence_id="input-tracking:r-legacy",
        occurred_at=now.isoformat(),
        context=ctx,
    )
    conn.execute("BEGIN")
    semantic, _ = memory._stores(conn)
    saved = semantic.save_with_result(
        "food", "likes mint", ConsolidationOrigin("b-legacy")
    )
    assert "error" not in memory.forgetting.register_sources(
        "semantic",
        saved.id,
        saved.version,
        groups=("r-legacy",),
        evidence_id="consolidation-batch:b-legacy",
        context=ctx,
        transaction=conn,
    )
    conn.commit()
    assert memory.get_provenance("semantic", saved.id, saved.version)["state"] == (
        "unknown"
    )

    schema.migrate(conn)
    conn.commit()
    assert memory.get_provenance("semantic", saved.id, saved.version)["state"] == (
        "known"
    )

    deleted = memory.execute(
        {
            "operation_id": "del-legacy-consolidated",
            "kind": "semantic",
            "action": "delete",
            "expected_version": saved.version,
            "payload": {"id": saved.id},
        },
        ctx,
    )
    assert deleted["status"] == "deleted"
    state = memory.forgetting.get_forgetting("del-legacy-consolidated")
    assert state["state"] == "complete", state
    unresolved = conn.execute(
        "SELECT group_id FROM history_groups WHERE group_id LIKE 'unresolved:memory:%'"
    ).fetchall()
    assert unresolved == []
    conn.close()
