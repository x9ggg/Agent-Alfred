"""Candidate review counterexamples, using the real export lifecycle."""

import inspect
import json
import os
import sys
import threading
import zipfile

import pytest

from agent_alfred.evals.deterministic.ops_support import GATE, ops_host, run
from agent_alfred.evals.deterministic.test_runtime_tools import calls
from agent_alfred.evals.deterministic.test_trace_export import contents, export
from agent_alfred.messages import TextBlock, ToolCallBlock
from agent_alfred.runtime.host import RuntimeHost
from agent_alfred.tools import Tool, ToolSuccess
from agent_alfred.tools.calendar import object_schema
from agent_alfred.trace_export.errors import ExportError


def descriptors():
    result = {}
    for name in os.listdir("/dev/fd"):
        try:
            fd = int(name)
            info = os.fstat(fd)
            result[fd] = (info.st_dev, info.st_ino)
        except OSError:
            pass
    return result


def test_std01_interrupted_constructor_return_remains_host_owned(tmp_path):
    with ops_host(tmp_path, [GATE, "done"]) as (host, *_):
        before = descriptors()
        lines, start = inspect.getsourcelines(RuntimeHost.attach_trace_exports)
        boundary = start + next(
            i for i, line in enumerate(lines) if "self.trace_exports = exports" in line
        )

        def interrupt(frame, event, arg):
            if (
                event == "line"
                and frame.f_code.co_name == "attach_trace_exports"
                and frame.f_lineno == boundary
            ):
                raise KeyboardInterrupt("fixture constructor return")
            return interrupt

        owned = {}
        try:
            sys.settrace(interrupt)
            with pytest.raises(KeyboardInterrupt):
                host.attach_trace_exports(tmp_path / "state", tmp_path / "traces")
            sys.settrace(None)
            owned = {
                fd: identity
                for fd, identity in descriptors().items()
                if fd not in before
            }
            assert host.trace_exports is not None
            assert host.close()
            assert not {
                fd: identity
                for fd, identity in descriptors().items()
                if owned.get(fd) == identity
            }
        finally:
            sys.settrace(None)
            assert host.close()
            # Clean up a failing pre-fix reproduction without hiding the assertion.
            for fd, identity in descriptors().items():
                if owned.get(fd) == identity:
                    os.close(fd)


def test_std02_stale_cleanup_cannot_release_successor_read_lease(tmp_path, monkeypatch):
    with ops_host(tmp_path, [GATE, "done"]) as (host, *_):
        rid, _ = run(host)
        service, first = export(host, tmp_path, rid)
        old = service._task
        waiting, entered, release, finished = (threading.Event() for _ in range(4))
        real_wait = old.wake.wait

        def wait(timeout=None):
            waiting.set()
            return real_wait(timeout)

        monkeypatch.setattr(old.wake, "wait", wait)
        old.wake.set()
        assert waiting.wait(5)
        original = service._cleanup

        def cleanup(task):
            if task is old and threading.current_thread() is old.thread:
                entered.set()
                assert release.wait(5)
                original(task)
                finished.set()
            else:
                original(task)

        monkeypatch.setattr(service, "_cleanup", cleanup)
        try:
            assert service.cancel(first["task_id"])["cleanup"] == "released"
            assert entered.wait(5)
            second = service.wait(service.start(rid)["task_id"])
            assert second["state"] == "ready", second
            release.set()
            assert finished.wait(5)
            with pytest.raises(ExportError, match="busy"):
                with service.leases.deleting(rid):
                    pass
            assert service.status(second["task_id"])["state"] == "ready"
            service.cancel(second["task_id"])
        finally:
            release.set()


@pytest.mark.parametrize("padding", [0, 100000, 300000])
@pytest.mark.parametrize("mode", ["share", "diagnostic"])
def test_spec01_embedded_sensitive_fields_are_protected_in_all_representations(
    tmp_path, padding, mode
):
    sensitive = "previously-unknown-sensitive-field"
    body = (
        "Result follows: "
        + json.dumps({"password": sensitive})
        + " END"
        + "中" * padding
    )
    tool = Tool(
        "result",
        "fixture",
        object_schema({}),
        lambda a, c: ToolSuccess((TextBlock(body),)),
        "local_read",
    )
    with ops_host(
        tmp_path,
        [GATE, calls(ToolCallBlock("call", "result", {})), "done"],
        tools=(tool,),
    ) as (host, *_):
        rid, _ = run(host)
        service, task = export(host, tmp_path, rid, mode)
        assert task["state"] == "ready", task
        output = contents(service, task)
        assert all(sensitive.encode() not in raw for raw in output.values())
        if mode == "diagnostic":
            assert any(b"Result follows:" in raw for raw in output.values())


@pytest.mark.parametrize("conflict", [999, False, "0"])
def test_spec02_conflicting_step_identity_rejects_entire_export(tmp_path, conflict):
    with ops_host(tmp_path, [GATE, "done"]) as (host, *_):
        rid, _ = run(host)
        path = next((tmp_path / "traces").glob("*/*/trace.jsonl"))
        events = [json.loads(line) for line in path.read_text().splitlines()]
        next(e for e in events if e["payload_name"] == "step.started")["payload"][
            "step_index"
        ] = conflict
        path.write_text("".join(json.dumps(e) + "\n" for e in events))
        service, task = export(host, tmp_path, rid)
        assert task["reason"] == "unsafe_source", task
        assert task["cleanup"] == "released"
        assert task["download_token"] is None


@pytest.mark.parametrize("stage", ["after_trace_read", "before_ready"])
def test_spec03_ce03_protection_changes_after_content_read_and_before_ready(
    tmp_path, monkeypatch, stage
):
    with ops_host(tmp_path, [GATE, "newly-registered-late-secret"]) as (host, *_):
        rid, _ = run(host)
        trace = next((tmp_path / "traces").glob("*/*/trace.jsonl"))
        identity = (trace.stat().st_dev, trace.stat().st_ino)
        entered, release = threading.Event(), threading.Event()
        read, sync = os.pread, os.fsync
        armed = True

        def pause():
            nonlocal armed
            if armed:
                armed = False
                entered.set()
                assert release.wait(5)

        def after_read(fd, size, offset):
            raw = read(fd, size, offset)
            info = os.fstat(fd)
            if (
                stage == "after_trace_read"
                and threading.current_thread().name == "trace-export"
                and (info.st_dev, info.st_ino) == identity
            ):
                pause()
            return raw

        def before_ready(fd):
            sync(fd)
            if (
                stage == "before_ready"
                and threading.current_thread().name == "trace-export"
                and service._task.output is not None
                and fd == service._task.output.fd
            ):
                pause()

        monkeypatch.setattr(os, "pread", after_read)
        monkeypatch.setattr(os, "fsync", before_ready)
        service = host.attach_trace_exports(tmp_path / "state", tmp_path / "traces")
        task = service.start(rid, "diagnostic")
        try:
            assert entered.wait(5)
            if stage == "before_ready":
                path = next((tmp_path / "state/trace-exports").glob("*/archive.zip"))
                with zipfile.ZipFile(path) as archive:
                    assert archive.testzip() is None
            host._redactor.remember("newly-registered-late-secret")
        finally:
            release.set()
        result = service.wait(task["task_id"])
        assert result["state"] == "invalidated", result
        assert result["cleanup"] == "released"
        assert result["download_token"] is None


def test_spec03_ce07_real_fanout_gap_and_fake_wall_clock_rollback(tmp_path):
    from datetime import timedelta

    observed = []

    def tool_body(arguments, context):
        before = clock.wall_utc()
        context.events.progress("transient progress creates a real seq gap")
        clock.wall -= timedelta(hours=2)
        clock.monotonic_value += 1
        observed.append((before, clock.wall_utc()))
        return ToolSuccess((TextBlock("done"),))

    tool = Tool(
        "clock_move",
        "fixture",
        object_schema({}),
        tool_body,
        "local_read",
        emits_progress=True,
    )
    with ops_host(
        tmp_path,
        [GATE, calls(ToolCallBlock("call", "clock_move", {})), "done"],
        tools=(tool,),
    ) as (host, _, _, clock):
        rid, _ = run(host)
        path = next((tmp_path / "traces").glob("*/*/trace.jsonl"))
        original = path.read_bytes()
        source = [json.loads(line) for line in original.splitlines()]
        seq = [event["seq"] for event in source]
        assert any(b - a > 1 for a, b in zip(seq, seq[1:]))
        assert observed and observed[0][1] < observed[0][0]
        service, task = export(host, tmp_path, rid, "diagnostic")
        assert task["state"] == "ready", task
        records = [
            json.loads(line)
            for line in contents(service, task)["bundle/trace.jsonl"].splitlines()
        ]
        assert [event["seq"] for event in records] == seq
        assert [event["ts"] for event in records] == [event["ts"] for event in source]
        assert task["source_integrity"] == "verified_complete"
        assert path.read_bytes() == original


def test_c2_export_projection_idempotent_across_reconcile_and_repeated_consolidation(
    tmp_path,
):
    from agent_alfred.evals.deterministic.test_memory_consolidation_service import (
        _complete_chat,
    )
    from agent_alfred.memory.commands import CommandContext
    from agent_alfred.memory.consolidation import ConsolidationLimits
    from agent_alfred.memory.types import ManualOrigin
    from agent_alfred.trace_export.service import TARGET, ExportProjection

    context = CommandContext(ManualOrigin("web"), "web")
    plans = [
        json.dumps(
            {
                "semantic": [
                    {
                        "action": "create",
                        "subject": f"topic-{batch_index}",
                        "fact": f"fact-{batch_index}",
                    }
                ],
                "episode_summary": f"summary-{batch_index}",
            }
        )
        for batch_index in range(2)
    ]
    with ops_host(tmp_path, plans) as (host, _, conn, _):
        host.attach_trace_exports(tmp_path / "state", tmp_path / "traces")
        memory = host.memory_service
        memory.consolidation._limits = ConsolidationLimits(source_threshold=2)

        saved = memory.execute(
            {
                "operation_id": "c2-save",
                "kind": "semantic",
                "action": "save",
                "payload": {"subject": "food", "fact": "likes cilantro"},
            },
            context,
        )
        deleted = memory.execute(
            {
                "operation_id": "c2-del",
                "kind": "semantic",
                "action": "delete",
                "expected_version": 1,
                "payload": {"id": saved["memory_id"]},
            },
            context,
        )
        assert deleted["status"] == "deleted"
        assert memory.forgetting.get_forgetting("c2-del")["state"] == "complete"
        assert memory.forgetting.managed_target_readable("memory/facts.md")
        assert memory.forgetting.managed_target_readable("memory/episodes.md")

        # Repeated projection reconciliation must neither fence mirrors nor
        # revert a completed forgetting operation back to cleaning.
        for _ in range(2):
            assert memory.forgetting.reconcile_projections(context) == {
                "status": "reconciled"
            }
            assert memory.forgetting.get_forgetting("c2-del")["state"] == "complete"
            assert conn.execute(
                "SELECT count(*) FROM forget_projection_unknown"
            ).fetchone() == (0,)
            assert memory.forgetting.managed_target_readable("memory/facts.md")
            assert memory.forgetting.managed_target_readable("memory/episodes.md")

        # Repeated consolidations must not revert completed forgetting to cleaning,
        # including after deleting a consolidated fact with isolated source groups.
        deleted_ops = ["c2-del"]
        for batch_index in range(2):
            for turn in range(2):
                _complete_chat(
                    memory,
                    conn,
                    "s-c2",
                    f"c2-run-{batch_index}-{turn}",
                    f"user message {batch_index}-{turn}",
                    f"assistant reply {batch_index}-{turn}",
                )
            gen = host.generate_consolidation("s-c2")
            assert gen.kind == "accepted", gen
            assert host.wait(gen.run_id).outcome == "completed"
            for op_id in deleted_ops:
                assert memory.forgetting.get_forgetting(op_id)["state"] == "complete"
            if batch_index == 0:
                fact_id = conn.execute(
                    "SELECT id FROM facts WHERE subject='topic-0'"
                ).fetchone()[0]
                del_cons = memory.execute(
                    {
                        "operation_id": "c2-del-consolidated",
                        "kind": "semantic",
                        "action": "delete",
                        "expected_version": 1,
                        "payload": {"id": fact_id},
                    },
                    context,
                )
                assert del_cons["status"] == "deleted"
                assert (
                    memory.forgetting.get_forgetting("c2-del-consolidated")["state"]
                    == "complete"
                )
                deleted_ops.append("c2-del-consolidated")
            assert memory.forgetting.managed_target_readable("memory/facts.md")
            assert memory.forgetting.managed_target_readable("memory/episodes.md")
        assert memory.forgetting.reconcile_projections(context) == {
            "status": "reconciled"
        }
        for op_id in deleted_ops:
            assert memory.forgetting.get_forgetting(op_id)["state"] == "complete"
        assert (
            conn.execute(
                "SELECT count(*) FROM memory_consolidation_batches "
                "WHERE session_id='s-c2' AND status='succeeded'"
            ).fetchone()
            == (2,)
        )

        # Direct ExportProjection contract checks: empty no-op, idempotent repeat,
        # and namespace isolation from bare 64-hex mirror signatures.
        projection = ExportProjection()
        assert projection.reconciliation_targets(conn) == (TARGET,)
        with host._store.transaction() as tx:
            tx.execute("BEGIN IMMEDIATE")
            assert projection.invalidate(tx, memories=(), isolated=()) == ()
            first = projection.invalidate(
                tx, memories=(("semantic", "m-check"),), isolated=("g-1",)
            )
            second = projection.invalidate(
                tx, memories=(("semantic", "m-check"),), isolated=("g-1",)
            )
            tx.commit()
        assert first == (TARGET,)
        assert second == ()
        sigs = [
            row[0]
            for row in conn.execute("SELECT signature FROM memory_mirror_invalidations")
        ]
        assert any(sig.startswith(f"{TARGET}:") for sig in sigs)


def test_c2_export_cleanup_port_without_inner_and_commands_preserves_cleanup_port(
    tmp_path,
):
    import sqlite3

    from agent_alfred import schema
    from agent_alfred.managed_state import ManagedStateDirectory
    from agent_alfred.memory.audit import AuditKey
    from agent_alfred.memory.commands import MemoryCommandService
    from agent_alfred.runtime.recording import RecordingStore
    from agent_alfred.trace_export.service import TARGET, ExportCleanupPort

    with ops_host(tmp_path, [GATE, "done"]) as (host, _, _, clock):
        exports = host.attach_trace_exports(tmp_path / "state", tmp_path / "traces")
        standalone = ExportCleanupPort(exports)
        assert standalone.verify(TARGET, 1) is True
        standalone.rebuild(TARGET, 1)
        with pytest.raises(ValueError, match="cleanup_port_unavailable"):
            standalone.verify("other:target", 1)
        with pytest.raises(ValueError, match="cleanup_port_unavailable"):
            standalone.rebuild("other:target", 1)

        calls_seen = []

        class CustomCleanupPort:
            def verify(self, target_id, generation):
                calls_seen.append(("verify", target_id, generation))
                return True

            def rebuild(self, target_id, generation):
                calls_seen.append(("rebuild", target_id, generation))

        conn = sqlite3.connect(":memory:")
        schema.migrate(conn)
        state = ManagedStateDirectory.acquire(tmp_path / "mirror-state")
        try:
            custom = CustomCleanupPort()
            composed = MemoryCommandService(
                recording_store=RecordingStore(conn, threading.Lock()),
                audit_key=AuditKey("test", b"x" * 32),
                clock=clock.wall_utc,
                cleanup_port=custom,
                file_state=state,
            )
            assert composed._cleanup_port is not composed.mirrors
            assert composed._cleanup_port.verify("custom:target", 3) is True
            composed._cleanup_port.rebuild("custom:target", 3)
            assert calls_seen == [
                ("verify", "custom:target", 3),
                ("rebuild", "custom:target", 3),
            ]
            # Mirror targets still route to MarkdownMirrors, not CustomCleanupPort.
            assert isinstance(
                composed._cleanup_port.verify("memory/facts.md", 0), bool
            )
            assert len(calls_seen) == 2

            default_svc = MemoryCommandService(
                recording_store=RecordingStore(conn, threading.Lock()),
                audit_key=AuditKey("test", b"x" * 32),
                clock=clock.wall_utc,
                file_state=state,
            )
            assert default_svc._cleanup_port is default_svc.mirrors
        finally:
            state.close()
            conn.close()


def test_h13_diagnostic_redaction_expanded_keys_unicode_escaped_json_and_home_resolve(
    tmp_path, monkeypatch
):
    from pathlib import Path

    from agent_alfred.redact import Redactor
    from agent_alfred.trace_export.sanitize import Sanitizer
    from agent_alfred.trace_export.text import SENSITIVE_KEYS, sensitive_fields

    expected_keys = {
        "api_key",
        "authorization",
        "token",
        "password",
        "secret",
        "access_token",
        "x-api-key",
        "x_api_key",
        "api-key",
        "apikey",
        "refresh_token",
        "id_token",
        "client_secret",
        "private_key",
        "proxy-authorization",
        "cookie",
        "set-cookie",
        "session_token",
    }
    assert expected_keys <= SENSITIVE_KEYS

    real_home = tmp_path / "real-home"
    real_home.mkdir()
    link_home = tmp_path / "link-home"
    link_home.symlink_to(real_home)
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: link_home))

    sanitizer = Sanitizer(
        "diagnostic",
        Redactor(()),
        tmp_path / "state",
        {"run_storage_id": "rs-1", "run_dir_name": "rd-1"},
    )
    assert str(link_home) in sanitizer.hidden
    assert str(real_home.resolve()) in sanitizer.hidden
    assert str(real_home.resolve()) not in sanitizer.text(
        f"path={real_home.resolve()}/secret.txt"
    )

    # All 18 keys redacted in both dict form and streaming text form.
    mapping = {key: f"VAL-{index}" for index, key in enumerate(sorted(expected_keys))}
    redacted_map = sanitizer.text(mapping)
    assert all(value == "***" for value in redacted_map.values())

    for key in sorted(expected_keys):
        secret = f"SECRET-{key}-VALUE"
        raw = json.dumps({key: secret, "keep": "visible"})
        parts = [raw[i : i + 5] for i in range(0, len(raw), 5)]
        masked = "".join(sensitive_fields(parts))
        assert secret not in masked
        assert '"keep": "visible"' in masked

    # Uppercase \uXXXX escapes (\u0050 -> 'P') across small chunk boundaries.
    upper = r'{"\u0050assword": "UPPER-SECRET", "ok": 1}'
    masked_upper = "".join(
        sensitive_fields([upper[i : i + 3] for i in range(0, len(upper), 3)])
    )
    assert "UPPER-SECRET" not in masked_upper
    assert '"ok": 1' in masked_upper

    # Backslash-escaped nested JSON strings inside logs/errors.
    nested = json.dumps(
        {
            "body": json.dumps(
                {
                    "api_key": "NESTED-KEY-SECRET",
                    "password": 'esc"quote-secret',
                    "client_secret": {"nested": "OBJ-SECRET"},
                    "visible": "keep-me",
                }
            )
        }
    )
    # Also inject double-escaped uppercase unicode key inside escaped JSON.
    nested_unicode = (
        r'{"err":"{\"\\u0050assword\":\"UNICODE-NESTED-SECRET\",\"ok\":\"yes\"}"}'
    )
    for sample, forbidden, kept in (
        (
            nested,
            ("NESTED-KEY-SECRET", "esc", "quote-secret", "OBJ-SECRET"),
            "keep-me",
        ),
        (nested_unicode, ("UNICODE-NESTED-SECRET",), "yes"),
    ):
        for step in (1, 7, len(sample)):
            chunks = [sample[i : i + step] for i in range(0, len(sample), step)]
            out = "".join(sensitive_fields(chunks))
            for secret in forbidden:
                assert secret not in out, (step, out)
            assert kept in out, (step, out)
            parsed = json.loads(out)
            assert isinstance(parsed, dict)

    # End-to-end diagnostic export redacts escaped nested JSON & uppercase \u0050.
    tool_body = (
        '{"nested": "{\\"api_key\\":\\"E2E-ESCAPED-SECRET\\",'
        '\\"x-api-key\\":\\"E2E-HEADER-SECRET\\"}", '
        '"\\u0050assword": "E2E-UPPER-SECRET", "keep": "E2E-VISIBLE"}'
    )
    tool = Tool(
        "nested_secret",
        "fixture",
        object_schema({}),
        lambda a, c: ToolSuccess((TextBlock(tool_body),)),
        "local_read",
    )
    with ops_host(
        tmp_path / "e2e",
        [GATE, calls(ToolCallBlock("call-h13", "nested_secret", {})), "done"],
        tools=(tool,),
    ) as (host, *_):
        rid, _ = run(host)
        service, task = export(host, tmp_path / "e2e", rid, "diagnostic")
        assert task["state"] == "ready", task
        exported = b"".join(contents(service, task).values())
        for secret in (
            b"E2E-ESCAPED-SECRET",
            b"E2E-HEADER-SECRET",
            b"E2E-UPPER-SECRET",
        ):
            assert secret not in exported
        assert b"E2E-VISIBLE" in exported


def test_h14_json_stream_surrogate_pairs_and_128kib_backslashes_stay_bounded(tmp_path):
    from agent_alfred.trace_export.json_stream import BLOCK, StringSpan

    # Surrogate pairs straddling BLOCK - 32 at every critical offset.
    for delta in range(-14, 15):
        prefix_len = BLOCK - 32 + delta
        raw_body = ("a" * prefix_len + r"\uD83D\uDE00" + "z" * 100).encode("ascii")
        path = tmp_path / f"surrogate_{delta}.json"
        path.write_bytes(raw_body)
        fd = os.open(path, os.O_RDONLY)
        try:
            span = StringSpan(fd, 0, len(raw_body), lambda: None)
            decoded = b"".join(span.chunks()).decode("utf-8")
        finally:
            os.close(fd)
        assert decoded == ("a" * prefix_len + "😀" + "z" * 100)

    # Unpaired surrogate at EOF raises ExportError("corrupt_trace").
    bad_path = tmp_path / "unpaired.json"
    bad_raw = rb"abc\uD83D"
    bad_path.write_bytes(bad_raw)
    fd = os.open(bad_path, os.O_RDONLY)
    try:
        span = StringSpan(fd, 0, len(bad_raw), lambda: None)
        with pytest.raises(ExportError, match="corrupt_trace"):
            list(span.chunks())
    finally:
        os.close(fd)

    # 128 KiB run of escaped backslashes yields bounded chunks without OOM.
    for prefix in (b"", b"a"):
        slash_raw = prefix + (b"\\\\" * 65536)
        slash_path = tmp_path / f"slashes_{len(prefix)}.json"
        slash_path.write_bytes(slash_raw)
        fd = os.open(slash_path, os.O_RDONLY)
        try:
            span = StringSpan(fd, 0, len(slash_raw), lambda: None)
            chunks = list(span.chunks())
        finally:
            os.close(fd)
        assert len(chunks) >= 2
        assert max(len(chunk) for chunk in chunks) <= BLOCK
        assert b"".join(chunks) == prefix + (b"\\" * 65536)


def test_m3_watchdog_exits_cleanly_when_cleanup_fails(tmp_path, monkeypatch):
    with ops_host(tmp_path, [GATE, "done"]) as (host, *_):
        rid, _ = run(host)
        service, ready = export(host, tmp_path, rid)
        task = service._task
        original_unlink = os.unlink

        def fail_unlink(path, *args, **kwargs):
            if str(path) == "archive.zip":
                raise OSError("fixture unlink failure")
            return original_unlink(path, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(os, "unlink", fail_unlink)
            # Download completes body write, then cleanup fails with reason=None.
            service.download(
                ready["task_id"], ready["download_token"], lambda raw: len(raw)
            )
            assert task.cleanup == "failed"
            task.thread.join(2.0)
            assert not task.thread.is_alive()

        # Once unlink recovers, cancel/status releases cleanly without permanent lock.
        released = service.cancel(ready["task_id"])
        assert released["cleanup"] == "released"
        assert service.released()
