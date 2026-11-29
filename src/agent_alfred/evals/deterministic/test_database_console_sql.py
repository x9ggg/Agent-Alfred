"""SQL boundary and result encoding without the Dashboard HTTP shroud."""

import pytest

from agent_alfred.database_console.catalog import OBJECTS, manifest
from agent_alfred.database_console.encode import cell, encode_rows
from agent_alfred.database_console.errors import ConsoleError
from agent_alfred.database_console.project import open_dataset
from agent_alfred.database_console.sql import inspect_sql, referenced_objects


def test_catalog_has_twenty_one_objects_and_exact_columns():
    names = [item.name for item in OBJECTS]
    assert len(names) == 21
    listed = manifest()
    assert [item["name"] for item in listed] == names
    sessions = next(item for item in OBJECTS if item.name == "diag_sessions")
    assert sessions.column_names == ("session_id", "created_at", "activity_revision")


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO diag_sessions VALUES (1,2,3)",
        "UPDATE diag_sessions SET session_id=1",
        "DELETE FROM diag_sessions",
        "DROP TABLE diag_sessions",
        "BEGIN",
        "SELECT 1; SELECT 2",
        "EXPLAIN SELECT 1",
        "EXPLAIN QUERY PLAN SELECT 1",
        "PRAGMA query_only",
        "SELECT ? FROM diag_sessions",
        "WITH RECURSIVE t(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM t) "
        "SELECT * FROM t",
        "ATTACH ':memory:' AS x",
        "SELECT * FROM main.diag_sessions",
        "SELECT json_valid('{}',1)",
        "REPLACE INTO diag_sessions VALUES (1,2,3)",
    ],
)
def test_inspect_sql_rejects_forbidden_shapes(sql):
    with pytest.raises(ConsoleError) as caught:
        inspect_sql(sql)
    assert caught.value.code == "sql_rejected"


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT sqlite_version()",
        "SELECT random()",
        "SELECT * FROM sqlite_schema",
        "SELECT rowid FROM diag_sessions",
        "SELECT * FROM json_each('[]')",
        "SELECT * FROM sessions",
        "SELECT * FROM main.diag_sessions",
        "SELECT json_valid('{}',1)",
        "WITH t(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM t) SELECT * FROM t",
    ],
)
def test_authorizer_rejects_functions_and_schema(sql):
    conn = open_dataset()
    try:
        with pytest.raises(ConsoleError) as caught:
            referenced_objects(conn, sql)
        assert caught.value.code == "sql_rejected"
    finally:
        conn.close()


def test_replace_function_is_allowed():
    inspect_sql("SELECT replace('abc','a','z')")
    conn = open_dataset()
    try:
        assert referenced_objects(conn, "SELECT replace('abc','a','z')") == ()
    finally:
        conn.close()


@pytest.mark.parametrize(
    "sql",
    [
        "WITH t(x) AS (SELECT 1) SELECT x FROM t",
        "SELECT date()",
        "SELECT time()",
        "SELECT datetime()",
        "SELECT 1 ORDER BY (1)",
        "SELECT count(*) FROM diag_sessions GROUP BY (session_id)",
        "SELECT 1 LIMIT (1)",
    ],
)
def test_cte_column_list_and_zero_arg_date_are_allowed(sql):
    inspect_sql(sql)
    conn = open_dataset()
    try:
        referenced_objects(conn, sql)
    finally:
        conn.close()


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT coalesce(json_valid('{}',1),0)",
        'SELECT "json_valid"(\'{}\',1)',
        "SELECT * FROM (main.diag_sessions)",
        "SELECT * FROM diag_sessions a, main.diag_sessions b",
        "SELECT json_valid('{\"a\":1}',1) AS x",
        "SELECT `json_valid`('{}',1)",
        "SELECT * FROM 'main'.'diag_sessions'",
        "SELECT * FROM `main`.`diag_sessions`",
    ],
)
def test_nested_quoted_and_grouped_schema_are_rejected(sql):
    with pytest.raises(ConsoleError) as caught:
        inspect_sql(sql)
    assert caught.value.code == "sql_rejected"


def test_trailing_semicolon_and_comment_are_one_select():
    inspect_sql("SELECT 1 /* ; */ -- ;\n ;")


def test_literal_semicolon_is_not_a_second_statement():
    inspect_sql("SELECT 'a;b' FROM diag_sessions")


def test_referenced_objects_on_empty_dataset():
    conn = open_dataset()
    try:
        assert referenced_objects(conn, "SELECT 1") == ()
        assert referenced_objects(conn, "SELECT session_id FROM diag_sessions") == (
            "diag_sessions",
        )
        with pytest.raises(ConsoleError) as caught:
            referenced_objects(conn, "SELECT * FROM sessions")
        assert caught.value.code == "sql_rejected"
        names = referenced_objects(
            conn,
            "WITH x AS (SELECT 1 AS session_id) SELECT * FROM x",
        )
        assert names == ()
    finally:
        conn.close()


def test_cell_types_and_non_finite_real():
    assert cell(None) == {"type": "null"}
    assert cell(9223372036854775807) == {
        "type": "integer",
        "value": "9223372036854775807",
    }
    assert cell(1.25) == {"type": "real", "value": 1.25}
    assert cell("a") == {"type": "text", "value": "a"}
    assert cell(b"\x00\xff") == {"type": "blob", "hex": "00ff", "byte_length": 2}
    with pytest.raises(ConsoleError) as caught:
        cell(float("nan"))
    assert caught.value.code == "data_invalid"


def test_encode_empty_keeps_columns():
    payload = encode_rows({"read_at": "t"}, ["id"], iter(()))
    assert payload["columns"] == ["id"]
    assert payload["rows"] == []
    assert payload["returned_rows"] == 0
    assert payload["truncated"] is False


def test_encode_truncates_at_one_thousand_rows():
    def rows():
        for index in range(1001):
            yield (index,)

    payload = encode_rows({"read_at": "t"}, ["n"], rows())
    assert payload["returned_rows"] == 1000
    assert payload["truncated"] is True
    assert payload["truncation_reasons"] == ["rows"]
    assert payload["rows"][0][0]["value"] == "0"
    assert payload["rows"][-1][0]["value"] == "999"


def test_null_cell_is_not_empty_text():
    payload = encode_rows({}, ["a"], iter([(None,), ("",)]))
    assert payload["rows"][0][0] == {"type": "null"}
    assert payload["rows"][1][0] == {"type": "text", "value": ""}


def test_success_json_never_exceeds_two_mib():
    from agent_alfred.database_console.budget import RESULT_JSON_LIMIT
    from agent_alfred.database_console.encode import dump

    text = "测" * 80_000

    def rows():
        for index in range(20):
            yield (text, index)

    payload = encode_rows({"read_at": "t", "objects": []}, ["t", "i"], rows())
    raw = dump(payload)
    assert len(raw) <= RESULT_JSON_LIMIT
    assert payload["truncated"] is True
    assert "bytes" in payload["truncation_reasons"]


def test_success_json_can_land_on_exact_two_mib():
    from agent_alfred.database_console.budget import RESULT_JSON_LIMIT
    from agent_alfred.database_console.encode import dump

    envelope = {"read_at": "t", "objects": []}
    low, high = 0, RESULT_JSON_LIMIT
    exact = None
    while low <= high:
        mid = (low + high) // 2
        try:
            payload = encode_rows(envelope, ["t"], iter([("x" * mid,)]))
        except ConsoleError:
            high = mid - 1
            continue
        size = len(dump(payload))
        if size == RESULT_JSON_LIMIT:
            exact = payload
            break
        if size < RESULT_JSON_LIMIT:
            low = mid + 1
        else:
            high = mid - 1
    assert exact is not None
    assert len(dump(exact)) == RESULT_JSON_LIMIT
    assert exact["truncated"] is False


def test_first_row_over_two_mib_is_result_too_large():
    with pytest.raises(ConsoleError) as caught:
        encode_rows({"read_at": "t"}, ["t"], iter([("x" * 3_000_000,)]))
    assert caught.value.code == "result_too_large"


def test_peek_after_row_limit_does_not_become_eof():
    def rows():
        for index in range(1000):
            yield (index,)
        raise ConsoleError("query_timeout")

    with pytest.raises(ConsoleError) as caught:
        encode_rows({"read_at": "t"}, ["n"], rows())
    assert caught.value.code == "query_timeout"


def test_peek_invalid_value_after_row_limit_fails_closed():
    def rows():
        for index in range(1000):
            yield (index,)
        yield (float("nan"),)

    with pytest.raises(ConsoleError) as caught:
        encode_rows({"read_at": "t"}, ["n"], rows())
    assert caught.value.code == "data_invalid"


def test_sixty_five_columns_rejected_before_rows():
    columns = [f"c{index}" for index in range(65)]
    with pytest.raises(ConsoleError) as caught:
        encode_rows({"read_at": "t"}, columns, iter(()))
    assert caught.value.code == "invalid_request"


def test_protected_input_budget_is_sixty_four_mib():
    from agent_alfred.database_console.budget import PROTECTED_INPUT_LIMIT
    from agent_alfred.database_console.project import Budget

    budget = Budget()
    budget.add(PROTECTED_INPUT_LIMIT)
    with pytest.raises(ConsoleError) as caught:
        budget.add(1)
    assert caught.value.code == "input_too_large"


def test_open_source_rejects_corrupt_and_does_not_change_journal(tmp_path):
    import sqlite3

    from agent_alfred.database_console.project import open_source

    path = tmp_path / "db.sqlite3"
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE t(x)")
    journal = conn.execute("PRAGMA journal_mode").fetchone()[0]
    conn.close()
    identity = (path.stat().st_dev, path.stat().st_ino)
    source = open_source(str(path), identity)
    try:
        assert source.execute("PRAGMA query_only").fetchone()[0] == 1
        assert source.execute("PRAGMA temp_store").fetchone()[0] == 2
        assert source.execute("PRAGMA journal_mode").fetchone()[0] == journal
    finally:
        source.close()
    later = sqlite3.connect(path)
    try:
        assert later.execute("PRAGMA journal_mode").fetchone()[0] == journal
    finally:
        later.close()
    bad = tmp_path / "bad.sqlite3"
    bad.write_bytes(b"not-a-database")
    with pytest.raises(ConsoleError) as caught:
        open_source(str(bad), (bad.stat().st_dev, bad.stat().st_ino))
    assert caught.value.code == "database_unavailable"


def test_truncated_payload_stays_within_two_mib_after_flags():
    from agent_alfred.database_console.budget import RESULT_JSON_LIMIT
    from agent_alfred.database_console.encode import dump

    envelope = {
        "query_id": "q",
        "instance_id": "i",
        "memory_revision": "1",
        "protection_version": "1",
        "read_at": "t",
        "objects": ["diag_sessions"],
        "coverage": {},
    }
    payload = encode_rows(envelope, ["t"], iter([("x" * 80_000,) for _ in range(40)]))
    assert len(dump(payload)) <= RESULT_JSON_LIMIT
    assert payload["truncated"] is True


def test_hard_heap_limit_applies_only_in_worker_process():
    import subprocess
    import sys

    from agent_alfred.database_console.budget import SQLITE_HEAP_LIMIT
    from agent_alfred.database_console.sqlite_limits import current_hard_heap_limit

    before = current_hard_heap_limit()
    script = """
import json
from agent_alfred.database_console.sqlite_limits import (
    apply_heap_limit, current_hard_heap_limit,
)
from agent_alfred.database_console.project import open_dataset
from agent_alfred.database_console.cursor import DATASET_URI, query
apply_heap_limit()
conn = open_dataset(DATASET_URI)
try:
    conn.execute("INSERT INTO diag_sessions(session_id, created_at, activity_revision) "
                 "VALUES ('same-engine', '2026-09-16T00:00:00Z', 0)")
    conn.commit()
    with query("SELECT session_id FROM diag_sessions") as cursor:
        row = cursor.fetchone()
        assert cursor.fetchone() is None
    print(json.dumps({
        "native_heap": current_hard_heap_limit(),
        "dbapi_heap": conn.execute("PRAGMA hard_heap_limit").fetchone()[0],
        "temp_store": conn.execute("PRAGMA temp_store").fetchone()[0],
        "shared_row": row,
    }))
finally:
    conn.close()
"""
    import json

    result = subprocess.run(
        [sys.executable, "-c", script],
        env={}, capture_output=True, text=True, timeout=10
    )
    assert result.returncode == 0, (result.returncode, result.stdout, result.stderr)
    assert json.loads(result.stdout) == {
        "native_heap": SQLITE_HEAP_LIMIT,
        "dbapi_heap": SQLITE_HEAP_LIMIT,
        "temp_store": 2,
        "shared_row": ["same-engine"],
    }
    assert current_hard_heap_limit() == before


def test_memory_temp_store_sort_leaves_no_temp_files(tmp_path, monkeypatch):
    from agent_alfred.database_console.project import open_dataset

    monkeypatch.setenv("TMPDIR", str(tmp_path))
    monkeypatch.setenv("TMP", str(tmp_path))
    conn = open_dataset()
    try:
        assert conn.execute("PRAGMA temp_store").fetchone()[0] == 2
        options = {row[0] for row in conn.execute("PRAGMA compile_options")}
        assert any(item.startswith("TEMP_STORE=") for item in options)
        conn.executemany(
            "INSERT INTO diag_sessions(session_id, created_at, activity_revision) "
            "VALUES (?,?,?)",
            [(f"s-{index}", "2026-01-01T00:00:00Z", index) for index in range(2000)],
        )
        list(
            conn.execute(
                "SELECT session_id FROM diag_sessions "
                "ORDER BY session_id || created_at || activity_revision"
            )
        )
        leftovers = [
            path.name
            for path in tmp_path.iterdir()
            if path.name.startswith("etilqs") or path.name.startswith("sqlite")
        ]
        assert leftovers == []
    finally:
        conn.close()


def test_packaged_worker_entry_executes_select(tmp_path):
    import json
    import sqlite3
    import subprocess
    import sys
    from importlib.resources import files

    from agent_alfred import schema

    path = tmp_path / "db.sqlite3"
    conn = sqlite3.connect(path)
    schema.migrate(conn)
    conn.close()
    identity = (path.stat().st_dev, path.stat().st_ino)
    worker = files("agent_alfred").joinpath("database_console", "worker.py")
    request = {
        "sql": "SELECT 1 AS n",
        "db_path": str(path),
        "identity": list(identity),
        "secrets": [],
        "min_length": 8,
        "remaining_s": 5,
        "read_at": "t",
        "query_id": "installed",
        "instance_id": "installed",
        "memory_revision": "0",
        "protection_version": "0",
        "barriers": {},
    }
    ran = subprocess.run(
        [sys.executable, str(worker)],
        input=json.dumps(request).encode(),
        env={},
        capture_output=True,
        check=True,
    )
    body = json.loads(ran.stdout)
    assert body["rows"][0][0]["value"] == "1"
    assert "error" not in body


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM pragma_database_list",
        "SELECT * FROM pragma_compile_options",
        "SELECT * FROM pragma_function_list",
        "SELECT * FROM dbstat",
        "SELECT count(*) FROM pragma_database_list",
        "SELECT count(*) FROM pragma_compile_options",
        "SELECT count(*) FROM pragma_function_list",
        "SELECT count(*) FROM dbstat",
        "WITH pragma_database_list AS (SELECT 1) SELECT * FROM pragma_database_list",
        (
            "WITH pragma_database_list AS (SELECT 1) "
            "SELECT count(*) FROM pragma_database_list"
        ),
        (
            "SELECT (WITH pragma_database_list AS (SELECT 1) SELECT 1), "
            "(SELECT count(*) FROM pragma_database_list)"
        ),
        (
            "SELECT (WITH dbstat AS (SELECT 1) SELECT 1), "
            "(SELECT count(*) FROM dbstat)"
        ),
        "WITH sqlite_schema AS (SELECT 1) SELECT * FROM sqlite_schema",
    ],
)
def test_h9_pragma_dbstat_and_cte_shadowing_rejected(sql):
    from agent_alfred.database_console.cursor import DATASET_URI, query

    conn = open_dataset(DATASET_URI)
    try:
        with pytest.raises(ConsoleError) as caught:
            referenced_objects(conn, sql)
        assert caught.value.code == "sql_rejected"
        with pytest.raises(ConsoleError) as cursor_caught:
            with query(sql):
                pass
        assert cursor_caught.value.code == "sql_rejected"
    finally:
        conn.close()


def test_h9_sql_guard_enforces_exact_db_and_cte_contract():
    import sqlite3

    from agent_alfred.database_console.sql import SqlGuard

    guard = SqlGuard(cte_names=frozenset({"my_cte", "pragma_database_list"}))
    assert (
        guard(sqlite3.SQLITE_READ, "diag_sessions", "session_id", "main", None)
        == sqlite3.SQLITE_OK
    )
    assert "diag_sessions" in guard.tables
    assert (
        guard(sqlite3.SQLITE_READ, "diag_sessions", "", None, None)
        == sqlite3.SQLITE_OK
    )
    assert (
        guard(sqlite3.SQLITE_READ, "diag_sessions", "session_id", None, None)
        == sqlite3.SQLITE_DENY
    )
    assert (
        guard(sqlite3.SQLITE_READ, "diag_sessions", "rowid", "main", None)
        == sqlite3.SQLITE_DENY
    )
    assert (
        guard(sqlite3.SQLITE_READ, "diag_sessions", "session_id", "temp", None)
        == sqlite3.SQLITE_DENY
    )
    assert (
        guard(sqlite3.SQLITE_READ, "diag_sessions", "session_id", "", None)
        == sqlite3.SQLITE_DENY
    )
    assert (
        guard(sqlite3.SQLITE_READ, "my_cte", "", None, None) == sqlite3.SQLITE_OK
    )
    assert "my_cte" not in guard.tables
    assert (
        guard(sqlite3.SQLITE_READ, "my_cte", "x", None, None) == sqlite3.SQLITE_DENY
    )
    assert (
        guard(sqlite3.SQLITE_READ, "undeclared_cte", "", None, None)
        == sqlite3.SQLITE_DENY
    )
    assert (
        guard(sqlite3.SQLITE_READ, "pragma_database_list", "", None, None)
        == sqlite3.SQLITE_DENY
    )


@pytest.mark.parametrize(
    "sql",
    [
        "WITH c(x) AS (SELECT 1) SELECT count(*) FROM c",
        "SELECT * FROM (WITH c(x) AS (SELECT 1) SELECT count(*) FROM c)",
        "WITH a AS (SELECT 1), b AS (SELECT count(*) FROM a) SELECT count(*) FROM b",
    ],
)
def test_h9_legitimate_ctes_succeed_in_discovery_and_cursor(sql):
    from agent_alfred.database_console.cursor import DATASET_URI, query

    conn = open_dataset(DATASET_URI)
    try:
        assert referenced_objects(conn, sql) == ()
        with query(sql) as cursor:
            assert cursor.fetchone() == (1,)
            assert cursor.fetchone() is None
    finally:
        conn.close()


def test_h11_ctypes_api_caching_progress_deadline_and_guards(monkeypatch):
    import sqlite3
    import time

    from agent_alfred.database_console import cursor as cursor_mod
    from agent_alfred.database_console import sqlite_limits

    assert cursor_mod._api() is cursor_mod._api()
    assert sqlite_limits._hard_heap_limit64() is sqlite_limits._hard_heap_limit64()

    conn = open_dataset(cursor_mod.DATASET_URI)
    try:
        with pytest.raises(ConsoleError) as caught:
            with cursor_mod.query(
                "WITH d(x) AS (VALUES(0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) "
                "SELECT count(*) FROM d a, d b, d c, d e, d f, d g",
                deadline=time.monotonic() + 0.01,
            ) as cur:
                cur.fetchone()
        assert caught.value.code == "query_timeout"
    finally:
        conn.close()

    class FakeLib:
        def __init__(self, *, col_name=b"c", errcode=0, text_ptr=0, size=0):
            self._col_name = col_name
            self._errcode = errcode
            self._text_ptr = text_ptr
            self._size = size

        def sqlite3_column_count(self, _stmt):
            return 1

        def sqlite3_column_name(self, _stmt, _idx):
            return self._col_name

        def sqlite3_errcode(self, _db):
            return self._errcode

        def sqlite3_column_type(self, _stmt, _idx):
            return 3

        def sqlite3_column_text(self, _stmt, _idx):
            return self._text_ptr

        def sqlite3_column_bytes(self, _stmt, _idx):
            return self._size

    with pytest.raises(ConsoleError) as nomem:
        cursor_mod.Cursor(
            FakeLib(col_name=None, errcode=sqlite3.SQLITE_NOMEM), 1, 1
        )
    assert nomem.value.code == "resource_limit"

    with pytest.raises(ConsoleError) as col_err:
        cursor_mod.Cursor(FakeLib(col_name=None, errcode=1), 1, 1)
    assert col_err.value.code == "sql_error"

    cur = cursor_mod.Cursor(FakeLib(text_ptr=None, size=5, errcode=0), 1, 1)
    with pytest.raises(ConsoleError) as null_ptr:
        cur._value(0)
    assert null_ptr.value.code == "sql_error"


def test_m14_encode_rows_is_linear_and_exact_across_digit_boundaries(monkeypatch):
    from agent_alfred.database_console import encode as encode_mod

    calls = 0
    real_dump = encode_mod.dump

    def counting_dump(payload):
        nonlocal calls
        calls += 1
        return real_dump(payload)

    monkeypatch.setattr(encode_mod, "dump", counting_dump)
    envelope = {"read_at": "2026-09-16T00:00:00Z", "objects": ["diag_sessions"]}
    for count in (9, 10, 99, 100, 999, 1000):
        calls = 0
        payload = encode_mod.encode_rows(
            envelope,
            ["id", "txt"],
            ((i, f"测-{i}") for i in range(count)),
        )
        assert payload["returned_rows"] == count
        assert payload["truncated"] is False
        assert calls <= 3, f"expected O(1) full envelope dumps, saw {calls}"


def test_h10_and_c2_sibling_diagnostic_projection_cleanup_port_and_reap(tmp_path):
    import sqlite3
    from types import SimpleNamespace

    from agent_alfred import schema
    from agent_alfred.clock import FakeClock
    from agent_alfred.database_console.service import (
        DIAGNOSTIC_TARGET,
        ConsoleCleanupPort,
        DatabaseConsole,
        DiagnosticProjection,
        QueryRecord,
    )
    from agent_alfred.redact import Redactor

    conn = sqlite3.connect(":memory:")
    schema.migrate(conn)
    try:
        proj = DiagnosticProjection()
        assert proj.reconciliation_targets(conn, memories=(), isolated=()) == (
            DIAGNOSTIC_TARGET,
        )
        first = proj.invalidate(
            conn, memories=(("semantic", "m1"),), isolated=("g1",)
        )
        second = proj.invalidate(
            conn, memories=(("semantic", "m1"),), isolated=("g1",)
        )
        assert first == (DIAGNOSTIC_TARGET,)
        assert second == ()
        keys = [
            row[0]
            for row in conn.execute("SELECT signature FROM memory_mirror_invalidations")
        ]
        assert len(keys) == 1 and keys[0].startswith(f"{DIAGNOSTIC_TARGET}:")
    finally:
        conn.close()

    console = DatabaseConsole(
        instance_id="inst",
        state=SimpleNamespace(path=tmp_path),
        redactor=Redactor(()),
        memory_revision=lambda: 0,
        clock=FakeClock(),
    )
    port = ConsoleCleanupPort(console)
    assert port.verify(DIAGNOSTIC_TARGET, 1) is True
    port.rebuild(DIAGNOSTIC_TARGET, 1)
    with pytest.raises(ValueError, match="cleanup_port_unavailable"):
        port.verify("other-target", 1)
    with pytest.raises(ValueError, match="cleanup_port_unavailable"):
        port.rebuild("other-target", 1)

    # _reap closes all remaining pipes even if stdin.close() fails
    closed_pipes = []

    class Pipe:
        def __init__(self, name, fail=False):
            self.name = name
            self.fail = fail
            self.closed = False

        def close(self):
            closed_pipes.append(self.name)
            self.closed = True
            if self.fail:
                raise OSError("stdin close failed")

    fake_proc = SimpleNamespace(
        pid=999999,
        stdin=Pipe("stdin", fail=True),
        stdout=Pipe("stdout"),
        stderr=Pipe("stderr"),
        poll=lambda: 0,
    )
    rec = QueryRecord(
        query_id="q1",
        created=0.0,
        expires=60.0,
        instance_id="inst",
        used=True,
        status="running",
        cleanup="pending",
        process=fake_proc,
        owner=fake_proc,
    )
    console._records["q1"] = rec
    console._reap(rec, fake_proc, "completed")
    assert closed_pipes == ["stdin", "stdout", "stderr"]
    assert rec.cleanup == "failed"
    assert console._cleanup_failed is True

    # _kill handles ProcessLookupError by falling through to wait -> _reap
    waited = []
    console2 = DatabaseConsole(
        instance_id="inst",
        state=SimpleNamespace(path=tmp_path),
        redactor=Redactor(()),
        memory_revision=lambda: 0,
        clock=FakeClock(),
    )
    polls = iter([None, 0])

    class ExitedProc:
        pid = 999998
        stdin = Pipe("in")
        stdout = Pipe("out")
        stderr = Pipe("err")

        def poll(self):
            return next(polls, 0)

        def wait(self, timeout=None):
            waited.append(timeout)
            return 0

    proc2 = ExitedProc()
    rec2 = QueryRecord(
        query_id="q2",
        created=0.0,
        expires=60.0,
        instance_id="inst",
        used=True,
        status="running",
        cleanup="pending",
        process=proc2,
        owner=proc2,
    )
    console2._records["q2"] = rec2
    console2._active = "q2"
    console2._kill(rec2, proc2, reason="query_cancelled")
    assert waited
    assert rec2.cleanup == "released"
    assert console2._active is None
    assert console2._cleanup_failed is False
