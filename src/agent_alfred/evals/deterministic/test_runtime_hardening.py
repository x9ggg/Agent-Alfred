"""Regression tests for core runtime & backend hardening fixes."""

from __future__ import annotations

import json
import os
import sqlite3
import threading
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from agent_alfred import schema
from agent_alfred.clock import FakeClock
from agent_alfred.connections import CredentialOverlay
from agent_alfred.events import (
    CapturingSink,
    FanOutSink,
    StepFinished,
)
from agent_alfred.loop.assistant import Assistant, tool_boundary_result
from agent_alfred.loop.budget import RunBudget
from agent_alfred.messages import (
    Message,
    TextBlock,
    ThinkingBlock,
    ToolCallBlock,
    ToolResultBlock,
)
from agent_alfred.model import (
    ClientSnapshot,
    ModelAssignment,
    ModelError,
    ModelRef,
    ModelRequest,
    ScriptedModel,
    ScriptedModelFactory,
)
from agent_alfred.pricing import (
    PriceQuote,
    StaticPriceBook,
    UserPriceOverride,
    project_cost,
)
from agent_alfred.redact import Redactor
from agent_alfred.resource_rollback import (
    IncompleteRollback,
    ResumableRollback,
    RollbackSlot,
)
from agent_alfred.runtime.accounting import safe_attempt, summary
from agent_alfred.runtime.evidence import read_evidence
from agent_alfred.runtime.host import RuntimeHost, SubmitRequest
from agent_alfred.runtime.model_settings import (
    ModelSettingsError,
    ModelSettingsStore,
    PinRecord,
    _validate_snapshot,
)
from agent_alfred.runtime.recording import RecordingStore
from agent_alfred.runtime.run_path import read_path
from agent_alfred.runtime.transport import VersionedTransportPool
from agent_alfred.settings import (
    DEFAULT_ENDPOINT_ID,
    DEFAULT_MODEL_ID,
    Settings,
    SettingsError,
    load_settings,
)
from agent_alfred.stream_fallback import OverallDeadlineExceeded
from agent_alfred.wiring import build_default_host


def _make_host(tmp_path: Path, *, script=None, env=None, allowlist=None):
    tmp_path.mkdir(parents=True, exist_ok=True)
    return build_default_host(
        state_dir=tmp_path / "state",
        factory=ScriptedModelFactory(ScriptedModel(script or [])),
        clock=FakeClock(),
        credentials=CredentialOverlay(env or {}, None),
        local_tool_allowlist=allowlist,
    )


def _client_snapshot(
    *,
    endpoint_id: str = DEFAULT_ENDPOINT_ID,
    model_id: str = DEFAULT_MODEL_ID,
    wire_style: str = "openai",
    config_version: str = "v1",
    retrieval_gate: ModelAssignment | None = None,
) -> ClientSnapshot:
    return ClientSnapshot(
        config_version=config_version,
        primary=ModelAssignment(endpoint_id, model_id, wire_style),
        retrieval_gate=retrieval_gate,
        api_key="k",
        stream=False,
        stream_fallback=True,
        overall_deadline_s=10.0,
        per_attempt_timeout_s=5.0,
        retrieval_gate_api_key="k" if retrieval_gate is not None else None,
    )


def _insert_session(conn: sqlite3.Connection, session_id: str) -> None:
    conn.execute(
        "INSERT INTO sessions(session_id, created_at, activity_revision) "
        "VALUES (?, '2026-08-28T12:00:00Z', ?)",
        (session_id, schema.allocate_activity_revision(conn)),
    )


def _insert_run(
    conn: sqlite3.Connection,
    run_id: str,
    *,
    session_id: str | None = None,
    phase: str = "accepted",
    outcome: str | None = None,
) -> None:
    if phase == "finished" and outcome is None:
        outcome = "completed"
    conn.execute(
        "INSERT INTO runs(run_id, session_id, purpose, phase, outcome, gateway, "
        "accepted_at, prompt_preview, activity_revision, admission_state) "
        "VALUES (?, ?, 'chat', ?, ?, 'cli', '2026-08-28T12:00:00Z', 'hi', ?, "
        "'admitted')",
        (run_id, session_id, phase, outcome, schema.allocate_activity_revision(conn)),
    )


# ---------------------------------------------------------------------------
# H1: apply_settings, settings_commands, and _validate_snapshot validation
# ---------------------------------------------------------------------------


def test_h1_apply_settings_validation_rejects_malformed_inputs(tmp_path: Path):
    host = _make_host(tmp_path)
    try:
        for bad_body in (None, [], "nope", 42):
            with pytest.raises(ModelSettingsError) as exc:
                host.apply_settings(bad_body)
            assert exc.value.code == "settings_invalid"

        base = dict(
            expected_revision=0,
            endpoint_id=DEFAULT_ENDPOINT_ID,
            model_id=DEFAULT_MODEL_ID,
        )
        # style: missing or invalid wire_style
        for bad_style in (
            {},
            {"wire_style": None},
            {"wire_style": "invalid"},
            {"wire_style": 1},
        ):
            with pytest.raises(ModelSettingsError) as exc:
                host.apply_settings({"op": "style", **base, **bad_style})
            assert exc.value.code == "settings_invalid"

        # display: non-str / non-None
        for bad_display in (123, True, [], {}):
            with pytest.raises(ModelSettingsError) as exc:
                host.apply_settings(
                    {"op": "display", **base, "display_name": bad_display}
                )
            assert exc.value.code == "settings_invalid"

        # price: invalid dimension or invalid value
        with pytest.raises(ModelSettingsError) as exc:
            host.apply_settings(
                {"op": "price", **base, "dimension": "bogus", "value": "1"}
            )
        assert exc.value.code == "settings_invalid"

        for bad_val in (True, False, 1.5, "NaN", "Infinity", "-1", "abc", []):
            with pytest.raises(ModelSettingsError) as exc:
                host.apply_settings(
                    {"op": "price", **base, "dimension": "output", "value": bad_val}
                )
            assert exc.value.code == "settings_invalid"

        # assign: empty string or unknown slot rejected, None/omitted accepted
        for bad_slot in ("", "other", 123):
            with pytest.raises(ModelSettingsError) as exc:
                host.apply_settings({"op": "assign", **base, "slot": bad_slot})
            assert exc.value.code == "settings_invalid"

        # Valid price + assign with omitted/None slot
        assert host.try_begin_mutation() is None
        try:
            host.apply_settings(
                {"op": "price", **base, "dimension": "output", "value": "2.5"}
            )
            host.apply_settings(
                {"op": "assign", **base, "expected_revision": 1, "slot": None}
            )
        finally:
            host.end_mutation()
    finally:
        host.close()


def test_h1_validate_snapshot_rejects_bad_pin_records(tmp_path: Path):
    store = ModelSettingsStore(tmp_path / "model_settings.json")
    snap = store.load()
    bad_pins = [
        PinRecord("", DEFAULT_MODEL_ID),
        PinRecord(DEFAULT_ENDPOINT_ID, "   "),
        PinRecord(DEFAULT_ENDPOINT_ID, DEFAULT_MODEL_ID, wire_style_override="grpc"),
        PinRecord(DEFAULT_ENDPOINT_ID, DEFAULT_MODEL_ID, display_name=123),  # type: ignore[arg-type]
        PinRecord(
            DEFAULT_ENDPOINT_ID,
            DEFAULT_MODEL_ID,
            price_override=UserPriceOverride(output=Decimal("-1")),
        ),
        PinRecord(
            DEFAULT_ENDPOINT_ID,
            DEFAULT_MODEL_ID,
            price_override=UserPriceOverride(output=Decimal("NaN")),
        ),
        PinRecord(
            DEFAULT_ENDPOINT_ID,
            DEFAULT_MODEL_ID,
            price_override="bad",  # type: ignore[arg-type]
        ),
    ]
    for bad in bad_pins:
        with pytest.raises(ModelSettingsError) as exc:
            _validate_snapshot(replace(snap, pins=(bad,)))
        assert exc.value.code == "settings_invalid"


def test_h1_style_change_on_assigned_model_verifies_assignability(tmp_path: Path):
    from agent_alfred.support_overrides import SupportOverride

    host = _make_host(tmp_path)
    try:
        # Mark anthropic wire_style unsupported for the currently assigned primary
        host._support_overrides.record(
            SupportOverride(
                endpoint_id=DEFAULT_ENDPOINT_ID,
                model_id=DEFAULT_MODEL_ID,
                wire_style="anthropic",
                reason="rejected",
                flip_rule="shape_mismatch_400",
                attempt_id="a1",
                status_code=400,
                body_excerpt="bad shape",
                run_id="r1",
                config_version="v1",
                observed_at="2026-08-28T12:00:00Z",
            )
        )
        assert host.try_begin_mutation() is None
        try:
            with pytest.raises(ModelSettingsError) as exc:
                host.apply_settings(
                    {
                        "op": "style",
                        "expected_revision": 0,
                        "endpoint_id": DEFAULT_ENDPOINT_ID,
                        "model_id": DEFAULT_MODEL_ID,
                        "wire_style": "anthropic",
                    }
                )
            assert exc.value.code == "not_assignable"
        finally:
            host.end_mutation()
    finally:
        host.close()


# ---------------------------------------------------------------------------
# H2: Redaction hardening
# ---------------------------------------------------------------------------


def test_h2_redactor_longest_first_keys_and_model_error_code():
    assert callable(Redactor.redact_text)
    assert hasattr(Redactor.redact_text, "__code__")

    redactor = Redactor(["shortsec", "shortsec-longer-secret"])
    assert redactor.redact_text("val=shortsec-longer-secret") == "val=***"
    redactor.remember("tiny", credential=True)
    redactor.remember("tiny-and-much-longer", credential=True)
    assert redactor.redact_text("x=tiny-and-much-longer") == "x=***"

    payload = {
        "X-Api-Key": "secret-a",
        "x_api_key": "secret-b",
        "api-key": "secret-c",
        "apikey": "secret-d",
        "refresh_token": "secret-e",
        "id_token": "secret-f",
        "client_secret": "secret-g",
        "private_key": "secret-h",
        "Proxy-Authorization": "secret-i",
        "Cookie": "secret-j",
        "Set-Cookie": "secret-k",
        "session_token": "secret-l",
        "key_with_shortsec-longer-secret": "ok",
    }
    redacted = redactor.redact_jsonable(payload)
    for k in (
        "X-Api-Key",
        "x_api_key",
        "api-key",
        "apikey",
        "refresh_token",
        "id_token",
        "client_secret",
        "private_key",
        "Proxy-Authorization",
        "Cookie",
        "Set-Cookie",
        "session_token",
    ):
        assert redacted[k] == "***"
    assert "key_with_***" in redacted
    assert "shortsec-longer-secret" not in str(redacted)

    err = ModelError(
        retryable=False,
        status_code=401,
        body_excerpt="bad shortsec-longer-secret",
        attempt_id="a1",
        code="err_shortsec-longer-secret",
    )
    redacted_err = redactor._redact_value(err)
    assert redacted_err.body_excerpt == "bad ***"
    assert redacted_err.code == "err_***"


def test_h2_recording_finalize_preserves_thinking_and_redacts_all_blocks():
    from agent_alfred.runtime.recording import RunRecorder
    from agent_alfred.runtime.work import WorkItem

    secret = "sk-thinking-secret-9999"
    redactor = Redactor([secret])
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    schema.migrate(conn)
    store = RecordingStore(conn, threading.RLock())
    fanout = FanOutSink(
        [CapturingSink(name="c", flush_at_run_end=True)], process_instance_id="p1"
    )
    recorder = RunRecorder(
        store=store,
        fanout=fanout,
        clock=FakeClock(),
        redactor=redactor,
        coordinator=SimpleNamespace(
            record_pending=lambda *a, **kw: None,
            record_complete=lambda *a, **kw: None,
            record_failed=lambda *a, **kw: None,
        ),
    )
    sid = "sess-1"
    rid = "run-1"
    _insert_session(conn, sid)
    _insert_run(conn, rid, session_id=sid, phase="running")
    conn.commit()
    item = WorkItem(
        run_id=rid,
        session_id=sid,
        request=SubmitRequest(message="hi", session_id=sid),
        snapshot=_client_snapshot(),
        client=ScriptedModel([]),
        accepted_at="2026-08-28T12:00:00Z",
        prompt_preview="hi",
    )
    reply = Message(
        role="assistant",
        blocks=(
            ThinkingBlock(f"thought {secret}", "sig-1"),
            TextBlock(f"answer {secret}"),
            ToolCallBlock("c1", "echo", {"api_key": secret, "msg": secret}),
        ),
    )
    recorder._finalize(
        conn, item, "completed", reply, "{}", now="2026-08-28T12:00:01Z"
    )
    row = conn.execute(
        "SELECT content FROM agent_log WHERE run_id=? AND role='assistant'", (rid,)
    ).fetchone()
    assert row is not None
    stored = json.loads(row[0])
    assert secret not in row[0]
    assert [b["type"] for b in stored] == ["thinking", "text", "tool_call"]
    assert stored[0]["text"] == "thought ***"
    assert stored[1]["text"] == "answer ***"
    assert stored[2]["input"] == {"api_key": "***", "msg": "***"}
    conn.close()


def test_h2_runs_mainbar_and_sessions_redact_telemetry():
    from agent_alfred.runtime.runs import _mainbar_pair, _MainBarRunRow
    from agent_alfred.runtime.sessions import _historic_message, _run_messages

    secret = "sk-telemetry-secret-1234"
    redactor = Redactor([secret])
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    schema.migrate(conn)
    _insert_session(conn, "s1")
    _insert_run(conn, "r1", session_id="s1")
    conn.execute(
        "UPDATE runs SET telemetry=? WHERE run_id='r1'",
        (json.dumps({"memory": {"aggregation": {"detail": secret, "token": "raw"}}}),),
    )
    conn.execute(
        "INSERT INTO agent_log(session_id, role, content, source, telemetry, "
        "created_at, run_id) "
        "VALUES ('s1', 'assistant', ?, 'cli', NULL, '2026-08-28T12:00:00Z', 'r1')",
        (json.dumps([{"type": "text", "text": f"reply {secret}"}]),),
    )
    pair = _mainbar_pair(conn, _MainBarRunRow("r1", "s1", 1), redactor)
    assert pair.aggregation == {"detail": "***", "token": "***"}

    # Non-dict telemetry does not crash
    conn.execute("UPDATE runs SET telemetry='[1,2]' WHERE run_id='r1'")
    pair2 = _mainbar_pair(conn, _MainBarRunRow("r1", "s1", 1), redactor)
    assert pair2.aggregation is None

    msgs = _run_messages(conn, "r1", redactor)
    assert msgs[0].blocks[0].text == "reply ***"
    assert msgs[0].telemetry is None

    hist = _historic_message(
        (
            99,
            "assistant",
            json.dumps([{"type": "text", "text": "ok"}]),
            "cli",
            json.dumps({"password": "pw", "x": secret}),
            "2026-08-28T12:00:00Z",
            None,
        ),
        redactor,
        session_id="s1",
    )
    assert hist.telemetry == {"password": "***", "x": "***"}
    hist_non_dict = _historic_message(
        (
            100,
            "assistant",
            json.dumps([{"type": "text", "text": "ok"}]),
            "cli",
            "[1, 2]",
            "2026-08-28T12:00:00Z",
            None,
        ),
        redactor,
        session_id="s1",
    )
    assert hist_non_dict.telemetry is None
    conn.close()


# ---------------------------------------------------------------------------
# H3: RunExecutor.execute protects settle() against finally exceptions
# ---------------------------------------------------------------------------


def test_h3_executor_always_calls_settle_when_finally_helper_raises():
    from agent_alfred.runtime.execution import RunExecutor
    from agent_alfred.runtime.work import WorkItem

    settled = []
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    schema.migrate(conn)
    store = RecordingStore(conn, threading.RLock())
    fanout = FanOutSink(
        [CapturingSink(name="c", flush_at_run_end=True)], process_instance_id="p1"
    )
    clock = FakeClock()

    class BrokenCoordinator:
        def execution_mark_running(self, started_at):
            return None

        def execution_publish_step_started(self, fanout, payload, envelope):
            return fanout.emit(payload, envelope)

        def record_connection_observation(self, item, outcome, error):
            raise RuntimeError("boom in observation")

    class SpyRecorder:
        def settle(self, item, **kwargs):
            settled.append((item.run_id, kwargs))

    executor = RunExecutor(
        coordinator=BrokenCoordinator(),
        recorder=SpyRecorder(),  # type: ignore[arg-type]
        store=store,
        factory=ScriptedModelFactory(ScriptedModel(["ok"])),
        settings=Settings(),
        clock=clock,
        redactor=Redactor(()),
        fanout=fanout,
        assistant=Assistant(clock=clock, settings=Settings()),
        work_queue=None,  # type: ignore[arg-type]
    )
    snap = _client_snapshot()
    item = WorkItem(
        run_id="r-settle",
        session_id=None,
        request=SubmitRequest(message="hi"),
        snapshot=snap,
        client=ScriptedModel(["ok"]),
        accepted_at="2026-08-28T12:00:00Z",
        prompt_preview="hi",
    )
    item.memory_telemetry["aggregation"] = {
        "bad": object()
    }  # triggers redact TypeError
    executor.execute(item)
    assert len(settled) == 1
    assert settled[0][0] == "r-settle"
    assert "aggregation" not in item.memory_telemetry
    conn.close()


# ---------------------------------------------------------------------------
# H4 & H6: Concurrency & VersionedTransportPool eviction
# ---------------------------------------------------------------------------


def test_h4_integrations_retry_cap_and_revision_check():
    from agent_alfred.integrations import MAX_RETRY_AFTER_S, Integrations
    from agent_alfred.integrations_http import HTTPResult

    clock = FakeClock(monotonic_value=100.0)
    integrations = Integrations({"TAVILY_API_KEY": "key-1"}, clock, Redactor(()))
    deadline = integrations._retry("9999999", 600)
    assert deadline == 100.0 + MAX_RETRY_AFTER_S

    class RotatingTransport:
        def request(self, path, key, payload, *, deadline, monotonic):
            del path, key, payload, deadline, monotonic
            # Simulate concurrent key rotation while probe HTTP is in flight
            integrations.publish({"TAVILY_API_KEY": "key-2"})
            return HTTPResult(status=200, data={"key": {}}, error=None)

    integrations.transport = RotatingTransport()
    integrations.probe()
    assert integrations.observation is None


def test_h4_rollback_slot_concurrent_begin_and_complete():
    slot = RollbackSlot()
    errors: list[BaseException] = []
    owners = [ResumableRollback() for _ in range(40)]

    def worker(batch):
        try:
            for owner in batch:
                slot.begin(owner)
                slot.complete(owner)
        except BaseException as exc:
            errors.append(exc)

    threads = [
        threading.Thread(target=worker, args=(owners[i::4],)) for i in range(4)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(5)
    assert errors == []
    assert slot.settled is True


def test_h4_events_flush_barrier_propagates_base_exception():
    class InterruptSink(CapturingSink):
        def flush(self, run_id: str):
            raise KeyboardInterrupt("stop")

    trailing = CapturingSink(name="trailing", flush_at_run_end=True)
    flushed = []
    orig_flush = trailing.flush

    def spy_flush(run_id: str):
        flushed.append(run_id)
        return orig_flush(run_id)

    trailing.flush = spy_flush  # type: ignore[method-assign]
    fanout = FanOutSink(
        [InterruptSink(name="first", flush_at_run_end=True), trailing],
        process_instance_id="p-int",
    )
    with pytest.raises(KeyboardInterrupt):
        fanout.flush_barrier("r-int")
    assert flushed == ["r-int"]


def test_h6_transport_pool_keeps_catalog_and_observation_on_first_client():
    closed = []
    pool = VersionedTransportPool(
        lambda snap: f"client:{snap.config_version}:{snap.model_id}",
        close=lambda client: closed.append(client),
    )
    pool.store_catalog("openai", {"models": ["m1"]})
    pool.store_observation("openai", {"state": "connected"})
    epoch_before = pool.catalog_epoch("openai")

    snap_v1 = _client_snapshot(endpoint_id="openai", model_id="m1", config_version="v1")
    assert pool.client_for(snap_v1) == "client:v1:m1"
    assert pool.cached_catalog("openai") == {"models": ["m1"]}
    assert pool.cached_observation("openai") == {"state": "connected"}
    assert pool.catalog_epoch("openai") == epoch_before

    # Different version evicts catalog, observation, and retires old client
    snap_v2 = replace(snap_v1, config_version="v2")
    assert pool.client_for(snap_v2) == "client:v2:m1"
    assert pool.cached_catalog("openai") is None
    assert pool.cached_observation("openai") is None
    assert pool.catalog_epoch("openai") == epoch_before + 1
    assert closed == ["client:v1:m1"]


# ---------------------------------------------------------------------------
# C2 Host seam: attach_trace_exports & attach_database_console with None port
# ---------------------------------------------------------------------------


def test_c2_host_seam_wraps_cleanup_port_when_none(tmp_path: Path):
    import inspect

    from agent_alfred.database_console.service import ConsoleCleanupPort
    from agent_alfred.trace_export.service import ExportCleanupPort

    source = inspect.getsource(RuntimeHost.attach_trace_exports)
    assert "self.trace_exports = exports" in source

    host = _make_host(tmp_path)
    try:
        host._memory_service._cleanup_port = None
        host._memory_service._projection_inventory_evidence_id = None
        host.attach_trace_exports(tmp_path / "state", tmp_path / "traces")
        assert isinstance(host._memory_service._cleanup_port, ExportCleanupPort)
        assert (
            host._memory_service._projection_inventory_evidence_id == "trace-export-v1"
        )
    finally:
        host.close()

    host2 = _make_host(tmp_path / "h2")
    try:
        host2._memory_service._cleanup_port = None
        host2._memory_service._projection_inventory_evidence_id = None
        fake_console = SimpleNamespace(
            note_writer=lambda: None,
            invalidate=lambda: None,
            _publish_protection=lambda: None,
            released=lambda: True,
            invalidate_and_wait=lambda: None,
        )
        host2.attach_database_console(fake_console)
        assert isinstance(host2._memory_service._cleanup_port, ConsoleCleanupPort)
        assert (
            host2._memory_service._projection_inventory_evidence_id
            == "database-console-v1"
        )
    finally:
        host2.close()


def test_c2_cross_branch_chained_cleanup_ports_dispatch_all_targets(tmp_path: Path):
    from agent_alfred.database_console.service import (
        DIAGNOSTIC_TARGET,
        ConsoleCleanupPort,
        DiagnosticProjection,
    )
    from agent_alfred.trace_export.service import (
        TARGET as EXPORT_TARGET,
    )
    from agent_alfred.trace_export.service import (
        ExportCleanupPort,
        ExportProjection,
    )

    rebuilt: list[tuple[str, int]] = []

    class InnerPort:
        def verify(self, target_id: str, generation: int) -> bool:
            return target_id == "mirror-target" and generation == 3

        def rebuild(self, target_id: str, generation: int) -> None:
            rebuilt.append((target_id, generation))

    console_calls: list[str] = []
    fake_console = SimpleNamespace(
        note_writer=lambda: None,
        invalidate=lambda: console_calls.append("invalidate"),
        _publish_protection=lambda: None,
        released=lambda: True,
        invalidate_and_wait=lambda: console_calls.append("invalidate_and_wait"),
    )

    host = _make_host(tmp_path)
    try:
        host._memory_service._cleanup_port = InnerPort()
        host.attach_database_console(fake_console)
        host.attach_trace_exports(tmp_path / "state", tmp_path / "traces")
        port = host._memory_service._cleanup_port
        assert isinstance(port, ExportCleanupPort)
        assert isinstance(port.inner, ConsoleCleanupPort)

        assert port.verify(EXPORT_TARGET, 1) is True
        assert port.verify(DIAGNOSTIC_TARGET, 2) is True
        assert port.verify("mirror-target", 3) is True
        port.rebuild(EXPORT_TARGET, 1)
        port.rebuild(DIAGNOSTIC_TARGET, 2)
        port.rebuild("mirror-target", 3)
        assert "invalidate_and_wait" in console_calls
        assert rebuilt == [("mirror-target", 3)]

        export_proj = ExportProjection()
        diag_proj = DiagnosticProjection()
        with host._store.transaction() as conn:
            assert export_proj.invalidate(
                conn, memories=(("semantic", "m1"),), isolated=("r1",)
            ) == (EXPORT_TARGET,)
            assert diag_proj.invalidate(
                conn, memories=(("semantic", "m1"),), isolated=("r1",)
            ) == (DIAGNOSTIC_TARGET,)
            assert export_proj.invalidate(
                conn, memories=(("semantic", "m1"),), isolated=("r1",)
            ) == ()
            assert diag_proj.invalidate(
                conn, memories=(("semantic", "m1"),), isolated=("r1",)
            ) == ()
    finally:
        host.close()


# ---------------------------------------------------------------------------
# M1-M9 Reliability & Correctness fixes
# ---------------------------------------------------------------------------


def test_m1_settings_rejects_nan_and_infinity():
    for bad in ("nan", "NaN", "inf", "Infinity", "-inf", "0", "-1"):
        with pytest.raises(SettingsError):
            load_settings({"AGENT_ALFRED_OVERALL_DEADLINE_S": bad})
        with pytest.raises(SettingsError):
            load_settings({"AGENT_ALFRED_PER_ATTEMPT_TIMEOUT_S": bad})

    for bad_float in (float("nan"), float("inf"), float("-inf"), 0.0, -1.0):
        with pytest.raises(SettingsError):
            Settings(overall_deadline_s=bad_float)
        with pytest.raises(SettingsError):
            Settings(per_attempt_timeout_s=bad_float)


def test_m2_probe_auth_drops_stale_observation_after_key_rotation(tmp_path: Path):
    from agent_alfred.evals.deterministic.test_auth_probe import _host

    env_path = tmp_path / ".env"
    env_path.write_text("OPENAI_API_KEY=sk-old\n", encoding="utf-8")
    host, _store, pool, _ = _host(tmp_path)
    host._credentials = CredentialOverlay({}, str(env_path))

    class RotatingAuthTransport:
        def request(self, method, url, *, headers, timeout):
            del method, url, headers, timeout
            env_path.write_text("OPENAI_API_KEY=sk-new\n", encoding="utf-8")
            host.reread_dotenv()
            return {"status": 204}

    host._auth_probe_transport = RotatingAuthTransport()
    try:
        host.probe_auth("openai")
        assert pool.cached_observation("openai") is None
    finally:
        host.close()


def test_m3_host_close_prefers_factory_close_over_invalidate_all(tmp_path: Path):
    called = []

    class CloseFactory(ScriptedModelFactory):
        def close(self):
            called.append("close")

        def invalidate_all(self):
            called.append("invalidate_all")

    host = build_default_host(
        state_dir=tmp_path / "state",
        factory=CloseFactory(ScriptedModel([])),
        clock=FakeClock(),
    )
    assert host.close() is True
    assert called == ["close"]


def test_m3_memory_and_skill_selector_propagate_pending_rollback(tmp_path: Path):
    from agent_alfred.runtime.memory import RunMemory
    from agent_alfred.runtime.skill_selector import select_skills
    from agent_alfred.runtime.work import WorkItem

    pending_owner = ResumableRollback()
    pending_owner.own(object(), lambda: (_ for _ in ()).throw(OSError("unclosed")))
    rollback_err = RuntimeError("create failed")
    IncompleteRollback(
        owner=pending_owner,
        failure=rollback_err,
        propagated=rollback_err,
        restored_cause=None,
        wrapper_cause=None,
    ).bind(rollback_err)

    class FailingFactory:
        def create(self, snap):
            del snap
            raise rollback_err

    clock = FakeClock()
    snap = _client_snapshot(
        retrieval_gate=ModelAssignment(DEFAULT_ENDPOINT_ID, DEFAULT_MODEL_ID, "openai")
    )
    item = WorkItem(
        run_id="r-rb",
        session_id=None,
        request=SubmitRequest(message="hi"),
        snapshot=snap,
        client=ScriptedModel([]),
        accepted_at="2026-08-28T12:00:00Z",
        prompt_preview="hi",
    )
    fanout = FanOutSink(
        [CapturingSink(name="c", flush_at_run_end=True)], process_instance_id="p-rb"
    )
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    schema.migrate(conn)
    memory = RunMemory(
        service=None,
        item=item,
        settings=Settings(),
        clock=clock,
        events=fanout,
        factory=FailingFactory(),
        answer_ledger=ScriptedModel([]),
        ledger_factory=lambda client, s: client,
        recording_store=RecordingStore(conn, threading.RLock()),
    )
    try:
        with pytest.raises(RuntimeError, match="create failed"):
            memory.evaluate(RunBudget(4), (), None)

        with pytest.raises(RuntimeError, match="create failed"):
            select_skills(memory, "", (), RunBudget(4), (), None)
    finally:
        conn.close()


def test_m4_assistant_deadline_emits_step_finished_stops_tools_and_per_step_duration():
    clock = FakeClock(monotonic_value=10.0)
    sink = CapturingSink(name="c", flush_at_run_end=True)
    fanout = FanOutSink([sink], process_instance_id="p-a")
    stopped = []

    class FakeTools:
        def schemas(self):
            return ()

        def stop_run(self, run_id, reason):
            stopped.append((run_id, reason))

    class DeadlineModel:
        def respond(self, request, *, events=None, deadline=None):
            del request, events, deadline
            clock.monotonic_value += 1.5
            raise OverallDeadlineExceeded()

    assistant = Assistant(clock=clock, settings=Settings())
    result = assistant.respond(
        "hello",
        client=DeadlineModel(),
        budget=RunBudget(4),
        working_memory=(),
        model=ModelRef(DEFAULT_ENDPOINT_ID, DEFAULT_MODEL_ID),
        run_id="r-dl",
        session_id=None,
        events=fanout,
        tools=FakeTools(),
    )
    assert result.outcome == "failed"
    assert result.error == "overall_deadline"
    assert stopped == [("r-dl", "overall_deadline")]
    step_finished = [
        e.payload for e in sink.events if isinstance(e.payload, StepFinished)
    ]
    assert len(step_finished) == 1
    assert step_finished[0].duration_ms == 1500

    # tool_boundary_result guards empty content and None operation_id
    exec_empty = SimpleNamespace(
        stop_reason="file_result_unverified",
        block=ToolResultBlock("c1", (), True),
        operation_id=None,
    )
    outcome, reply, error = tool_boundary_result(
        exec_empty, ToolCallBlock("c1", "write_file", {}), ["c2"], {}
    )
    assert outcome == "failed"
    assert error == "file_result_unverified"
    assert "未记录" in reply.blocks[0].text


def test_m5_run_path_tolerates_non_dict_telemetry(tmp_path: Path):
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    schema.migrate(conn)
    _insert_run(conn, "r-bad-tel")
    conn.execute("UPDATE runs SET telemetry='[1, 2, 3]' WHERE run_id='r-bad-tel'")
    result = read_path(
        RecordingStore(conn, threading.RLock()),
        Redactor(()),
        "r-bad-tel",
        tmp_path / "traces",
        "svc-1",
        "2026-08-28T12:00:00Z",
    )
    assert result is not None
    assert result["run_id"] == "r-bad-tel"
    conn.close()


def test_m6_anthropic_omits_unsigned_thinking_block():
    from agent_alfred.anthropic_native import AnthropicAdapter

    captured = []

    class FakeMessages:
        def create(self, **kwargs):
            captured.append(kwargs)
            return {
                "content": [{"type": "text", "text": "ok"}],
                "stop_reason": "end_turn",
                "usage": {
                    "input_tokens": 1,
                    "output_tokens": 1,
                    "cache_read_input_tokens": 0,
                    "cache_creation_input_tokens": 0,
                },
            }

    adapter = AnthropicAdapter(
        client=SimpleNamespace(messages=FakeMessages()),
        model=ModelRef("anthropic", "claude-3"),
    )
    req = ModelRequest(
        model=ModelRef("anthropic", "claude-3"),
        system=(TextBlock("sys"),),
        messages=(
            Message(
                "assistant",
                (
                    ThinkingBlock("unsigned", None),
                    ThinkingBlock("signed", "sig-abc"),
                    TextBlock("hello"),
                ),
            ),
            Message("assistant", (ThinkingBlock("only-unsigned", None),)),
        ),
    )
    res = adapter.respond(req)
    assert res.response is not None
    first_content = captured[0]["messages"][0]["content"]
    assert first_content == [
        {"type": "thinking", "thinking": "signed", "signature": "sig-abc"},
        {"type": "text", "text": "hello"},
    ]
    second_content = captured[0]["messages"][1]["content"]
    assert second_content == [{"type": "text", "text": ""}]


def test_m7_openai_usage_and_pricing_never_produce_negative_usd_and_caches_book():
    from agent_alfred.openai_compatible import _usage_from_sdk

    usage = _usage_from_sdk(
        SimpleNamespace(
            prompt_tokens=10,
            prompt_tokens_details=SimpleNamespace(
                cached_tokens=50, cache_write_tokens=None
            ),
            prompt_cache_hit_tokens=None,
            prompt_cache_miss_tokens=None,
            completion_tokens=5,
            completion_tokens_details=None,
            cost_in_usd_ticks=None,
        )
    )
    assert usage.uncached_input_tokens is None

    class FixedBook:
        def quote(self, endpoint_id, model_id, dimension):
            del endpoint_id, model_id, dimension
            return PriceQuote(Decimal("1"), "model_static")

    assert (
        project_cost(
            {"uncached_input_tokens": -10, "output_tokens": 5},
            FixedBook(),
            endpoint_id="openai",
            model_id="m",
        )["state"]
        == "unknown"
    )
    assert (
        project_cost(
            {
                "uncached_input_tokens": 10,
                "cache_read_tokens": -5,
                "output_tokens": 5,
            },
            FixedBook(),
            endpoint_id="openai",
            model_id="m",
        )["state"]
        == "unknown"
    )
    assert StaticPriceBook.packaged() is StaticPriceBook.packaged()


def test_m8_host_reread_dotenv_with_allowlist_and_retrieval_gate_invalidation(
    tmp_path: Path,
):
    env_path = tmp_path / ".env"
    env_path.write_text("TAVILY_API_KEY=key-1\n", encoding="utf-8")
    invalidated = []

    class SpyFactory(ScriptedModelFactory):
        def invalidate_endpoint(self, endpoint_id: str) -> None:
            invalidated.append(endpoint_id)

    host = build_default_host(
        state_dir=tmp_path / "state",
        factory=SpyFactory(ScriptedModel([])),
        clock=FakeClock(),
        credentials=CredentialOverlay({}, str(env_path)),
        local_tool_allowlist=(),
    )
    try:
        # Must not KeyError when web_search is omitted from allowlist policies
        host.reread_dotenv()

        assert host.try_begin_mutation() is None
        try:
            host.apply_settings(
                {
                    "op": "pin",
                    "expected_revision": 0,
                    "endpoint_id": "openai",
                    "model_id": "gpt-test",
                    "wire_style_override": "openai",
                }
            )
            invalidated.clear()
            host.apply_settings(
                {
                    "op": "assign",
                    "expected_revision": 1,
                    "endpoint_id": "openai",
                    "model_id": "gpt-test",
                    "slot": "retrieval_gate",
                }
            )
            assert "openai" in invalidated
        finally:
            host.end_mutation()
    finally:
        host.close()


def test_m8_evidence_rejects_fifo_and_uses_single_reading_transaction(tmp_path: Path):
    import hashlib

    conn = sqlite3.connect(":memory:", check_same_thread=False)
    schema.migrate(conn)
    run_id = "run-fifo"
    _insert_run(conn, run_id, phase="finished")
    digest = hashlib.sha256(run_id.encode()).hexdigest()[:32]
    bundle = tmp_path / "traces" / "2026-08-28" / f"120000Z-{digest}"
    bundle.mkdir(parents=True)
    (bundle / "meta.json").write_text(
        json.dumps(
            {
                "run_id": run_id,
                "run_storage_id": digest,
                "run_dir_name": bundle.name,
                "created_at": "2026-08-28T12:00:00Z",
                "process_instance_id": "p1",
            }
        ),
        encoding="utf-8",
    )
    os.mkfifo(bundle / "trace.jsonl")

    reads = []

    class CountingStore(RecordingStore):
        def reading(self):
            reads.append(True)
            return super().reading()

    evidence = read_evidence(
        CountingStore(conn, threading.RLock()),
        Redactor(()),
        run_id,
        tmp_path / "traces",
    )
    assert evidence is not None
    assert evidence["trace_status"] == "unavailable"
    assert len(reads) == 1
    conn.close()


def test_m9_accounting_caps_extreme_exponent_decimals():
    attempt = safe_attempt(
        {
            "attempt_id": "a-huge",
            "outcome": "committed",
            "model": {"endpoint_id": "openai", "model_id": "m"},
            "usage": {"endpoint_reported_cost_usd": "1e100000000"},
        },
        prices=None,
        at="2026-08-28T12:00:00Z",
    )
    assert "endpoint_reported_cost_usd" not in attempt["usage"]
    assert attempt["cost"]["state"] == "unknown"

    result = summary(
        [
            {
                "coverage": [],
                "attempts": [],
                "tools": [
                    {
                        "start_confirmation": "confirmed",
                        "cost": {
                            "kind": "reported",
                            "service": "tavily",
                            "unit": "credits",
                            "units": "1e100000000",
                        },
                    }
                ],
            }
        ]
    )
    assert result["tool_cost_states"]["unknown"] == 1
    assert result["tool_costs"] == []


def test_h2_tool_history_redacts_model_and_audit_and_caps_artifact_size(tmp_path: Path):
    import hashlib

    from agent_alfred.runtime.tool_history import (
        MAX_ARTIFACT_BYTES,
        HistoryError,
        ToolHistory,
    )

    secret = "sk-history-secret-987654"
    redactor = Redactor([secret])
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    schema.migrate(conn)
    run_id = "run-hist-1"
    _insert_run(conn, run_id, phase="finished")
    conn.execute(
        "INSERT INTO tool_metering(run_id, step_index, call_id, ordinal, tool_name, "
        "source_id, capability_id, effect, requested_at, start_confirmation, result, "
        "cost, model_delivery) VALUES (?, 0, 'c1', 0, 'echo', 'builtin', 'echo', "
        "'local_read', '2026-08-28T12:00:00Z', 'confirmed', 'succeeded', "
        "'{\"kind\":\"not_billable\"}', 'sent')",
        (run_id,),
    )
    conn.commit()
    digest = hashlib.sha256(run_id.encode()).hexdigest()[:32]
    trace_root = tmp_path / "traces"
    bundle = trace_root / "2026-08-28" / f"120000Z-{digest}"
    bundle.mkdir(parents=True)
    (bundle / "meta.json").write_text(
        json.dumps(
            {
                "run_id": run_id,
                "run_storage_id": digest,
                "run_dir_name": bundle.name,
                "created_at": "2026-08-28T12:00:00Z",
                "process_instance_id": "p1",
            }
        ),
        encoding="utf-8",
    )
    audit_text = f"audit payload with {secret}"
    audit_bytes = audit_text.encode("utf-8")
    event = {
        "seq": 1,
        "run_id": run_id,
        "process_instance_id": "p1",
        "step_index": 0,
        "payload": {
            "name": "tool.finished",
            "call_id": "c1",
            "tool_name": "echo",
            "model_content": f"model payload with {secret}",
            "audit_content": audit_text,
            "original_bytes": len(audit_bytes),
            "content_digest": hashlib.sha256(audit_bytes).hexdigest(),
        },
    }
    (bundle / "trace.jsonl").write_text(json.dumps(event) + "\n", encoding="utf-8")
    history = ToolHistory(RecordingStore(conn, threading.RLock()), redactor)
    try:
        model_view = history.read(trace_root, run_id, 0, "c1", projection="model")
        assert secret not in model_view["text"]
        assert "***" in model_view["text"]

        audit_view = history.read(trace_root, run_id, 0, "c1", projection="audit")
        assert secret not in audit_view["text"]
        assert "***" in audit_view["text"]

        # Oversized artifact rejected cleanly with history_resource_limit
        artifacts = bundle / "artifacts"
        artifacts.mkdir()
        artifact_path = artifacts / "tool-1.txt"
        with artifact_path.open("wb") as handle:
            handle.truncate(MAX_ARTIFACT_BYTES + 1)
        event["payload"]["audit_content"] = {
            "artifact": "artifacts/tool-1.txt",
            "bytes": MAX_ARTIFACT_BYTES + 1,
        }
        event["payload"]["original_bytes"] = MAX_ARTIFACT_BYTES + 1
        (bundle / "trace.jsonl").write_text(json.dumps(event) + "\n", encoding="utf-8")
        with pytest.raises(HistoryError, match="history_resource_limit"):
            history.read(trace_root, run_id, 0, "c1", projection="audit")
    finally:
        history.close()
        conn.close()


def test_h4_mcp_control_uses_local_started_thread_on_start_failure(monkeypatch):
    from agent_alfred.runtime.mcp_control import MCPControl

    ended = []
    fake_host = SimpleNamespace(
        _mcp=SimpleNamespace(
            directory=None,
            revision=1,
            rows={"srv": {"session": None}},
            config={},
            env={},
            redactor=Redactor(()),
            error=None,
        ),
        _configuration_lock=threading.RLock(),
        process_instance_id="p-mcp",
        try_begin_mutation=lambda owner=None: None,
        end_mutation=lambda owner=None: ended.append(owner),
    )
    control = MCPControl(fake_host)
    token = control.preview()["token"]

    def failing_start(self):
        # Even if another actor overwrote control.thread, submit must still
        # detect its own thread failed to start and release its mutation lease.
        control.thread = SimpleNamespace(mcp_owner=object(), _started=threading.Event())
        raise RuntimeError("thread start boom")

    monkeypatch.setattr(threading.Thread, "start", failing_start)
    with pytest.raises(RuntimeError, match="thread start boom"):
        control.submit(
            {
                "action": "cleanup",
                "operation_id": "op-1",
                "token": token,
                "server_key": "srv",
            }
        )
    assert len(ended) == 1
    assert control.get("op-1")["status"] == "failed"
    assert control.get("op-1")["error"] == "start_failed"


def test_m3_endpoint_factory_builtin_sdk_closed_on_build_failure(monkeypatch):
    from agent_alfred import attempt_io
    from agent_alfred.endpoint_factory import EndpointClientFactory
    from agent_alfred.endpoints import ModelEndpoint, ModelRoute

    closed = []

    class FakeOpenAI:
        def __init__(self, **kwargs):
            del kwargs
            self._client = SimpleNamespace(_transport=None, _mounts={})

        def close(self):
            closed.append(True)

    import openai

    monkeypatch.setattr(openai, "OpenAI", FakeOpenAI)
    monkeypatch.setattr(
        attempt_io,
        "install_http_boundary",
        lambda sdk: (_ for _ in ()).throw(RuntimeError("boundary failed")),
    )
    factory = EndpointClientFactory(
        clock=FakeClock(),
        endpoints=(
            ModelEndpoint(
                "openai",
                "https://api.openai.com/v1",
                "OPENAI_API_KEY",
                {"m": ModelRoute("openai", "/chat/completions")},
            ),
        ),
    )
    with pytest.raises(RuntimeError, match="boundary failed"):
        factory.create(_client_snapshot(endpoint_id="openai", model_id="m"))
    assert closed == [True]


def test_m4_assistant_step_finished_duration_is_per_step():
    from agent_alfred.evals.deterministic.test_runtime_tools import calls
    from agent_alfred.tools import Tool, ToolRegistry, ToolSuccess

    clock = FakeClock(monotonic_value=100.0)
    sink = CapturingSink(name="c", flush_at_run_end=True)
    fanout = FanOutSink([sink], process_instance_id="p-step")
    step_advances = [2.0, 0.5]
    responses = [calls(ToolCallBlock("c1", "ping", {})), "done"]

    class AdvancingModel(ScriptedModel):
        def respond(self, request, *, events=None, deadline=None):
            clock.monotonic_value += step_advances.pop(0)
            return super().respond(request, events=events, deadline=deadline)

    tools = ToolRegistry(
        (
            Tool(
                "ping",
                "ping",
                {"type": "object", "properties": {}},
                lambda args, ctx: ToolSuccess((TextBlock("pong"),)),
                "local_read",
            ),
        ),
        clock=clock,
    )
    assistant = Assistant(clock=clock, settings=Settings())
    res = assistant.respond(
        "hi",
        client=AdvancingModel(responses),
        budget=RunBudget(4),
        working_memory=(),
        model=ModelRef(DEFAULT_ENDPOINT_ID, DEFAULT_MODEL_ID),
        run_id="r-steps",
        session_id=None,
        events=fanout,
        tools=tools,
    )
    assert res.outcome == "completed"
    finished = [e.payload for e in sink.events if isinstance(e.payload, StepFinished)]
    assert [s.duration_ms for s in finished] == [2000, 500]


def test_m5_consolidate_binds_origin_passes_events_and_emits_step_finished():
    from agent_alfred.events import StepStarted
    from agent_alfred.runtime.execution import RunExecutor
    from agent_alfred.runtime.work import WorkItem

    conn = sqlite3.connect(":memory:", check_same_thread=False)
    schema.migrate(conn)
    clock = FakeClock(monotonic_value=50.0)
    sink = CapturingSink(name="c", flush_at_run_end=True)
    fanout = FanOutSink([sink], process_instance_id="p-cons")
    seen_events = []
    seen_origin = []

    class SpyLedger:
        model_results = ()

        def respond(self, request, *, events=None, deadline=None):
            del request, deadline
            seen_events.append(events)
            seen_origin.append(fanout._origin)
            clock.monotonic_value += 0.25
            return ScriptedModel(["ok"]).respond(
                ModelRequest(ModelRef(DEFAULT_ENDPOINT_ID, DEFAULT_MODEL_ID), None, ())
            )

    fake_memory = SimpleNamespace(
        consolidation=SimpleNamespace(
            begin_generation=lambda *a, **kw: {
                "status": "running",
                "batch_id": "b1",
                "revision": 1,
                "request": {},
                "candidate_refs": (),
                "source_run_ids": (),
            },
            thaw_request=lambda raw, on_attempt_preflight=None: ModelRequest(
                ModelRef(DEFAULT_ENDPOINT_ID, DEFAULT_MODEL_ID), None, ()
            ),
            finish_generation=lambda *a, **kw: {"status": "succeeded"},
        ),
        forgetting=SimpleNamespace(),
    )
    executor = RunExecutor(
        coordinator=SimpleNamespace(
            execution_publish_step_started=lambda f, p, e: f.emit(p, e),
        ),  # type: ignore[arg-type]
        recorder=SimpleNamespace(),  # type: ignore[arg-type]
        store=RecordingStore(conn, threading.RLock()),
        factory=ScriptedModelFactory(ScriptedModel([])),
        settings=Settings(),
        clock=clock,
        redactor=Redactor(()),
        fanout=fanout,
        assistant=Assistant(clock=clock, settings=Settings()),
        work_queue=None,  # type: ignore[arg-type]
        memory_service=fake_memory,
    )
    item = WorkItem(
        run_id="r-cons",
        session_id=None,
        request=SubmitRequest(message="s1", purpose="consolidation"),
        snapshot=_client_snapshot(),
        client=ScriptedModel([]),
        accepted_at="2026-08-28T12:00:00Z",
        prompt_preview="s1",
    )
    result = executor._consolidate(item, SpyLedger(), 50.0, RunBudget(4))
    assert result.outcome == "completed"
    assert seen_events == [executor._events]
    assert seen_origin[0] is not None and seen_origin[0].node_id == "consolidation"
    assert fanout._origin is None
    assert any(isinstance(e.payload, StepStarted) for e in sink.events)
    finished = [e.payload for e in sink.events if isinstance(e.payload, StepFinished)]
    assert len(finished) == 1
    assert finished[0].stop_reason == "end_turn"
    assert finished[0].duration_ms == 250
    conn.close()
