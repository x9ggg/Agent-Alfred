"""v20 adds captured endpoint provenance without inferring any old binding."""

import sqlite3

from agent_alfred import schema


def test_v20_preserves_legacy_runs_and_callers_transaction(monkeypatch):
    conn = sqlite3.connect(":memory:")
    registry = schema.MIGRATIONS
    with monkeypatch.context() as patch:
        patch.setattr(schema, "MIGRATIONS", registry[:19])
        schema.migrate(conn)
    schema.insert_accepted_run(
        conn, run_id="old", purpose="chat", session_id=None, gateway="cli",
        accepted_at="2026-10-25T00:00:00Z",
    )
    conn.execute("CREATE INDEX user_run_index ON runs(accepted_at)")
    conn.commit()
    previous = conn.execute("SELECT * FROM runs").fetchall()
    monkeypatch.setattr(schema, "MIGRATIONS", registry[:20])
    conn.execute("BEGIN")
    schema.migrate(conn)
    assert [row[:-1] for row in conn.execute("SELECT * FROM runs")] == previous
    assert conn.execute("SELECT endpoint_bindings FROM runs").fetchall() == [(None,)]
    assert conn.execute(
        "SELECT count(*) FROM sqlite_master WHERE name='user_run_index'"
    ).fetchone() == (1,)
    conn.rollback()
    assert conn.execute(
        "SELECT max(version) FROM schema_migrations"
    ).fetchone() == (19,)
    assert conn.execute("SELECT * FROM runs").fetchall() == previous
    schema.migrate(conn)
    conn.commit()
    schema.migrate(conn)
    assert conn.execute("SELECT count(*) FROM schema_migrations").fetchone() == (20,)
    conn.close()
