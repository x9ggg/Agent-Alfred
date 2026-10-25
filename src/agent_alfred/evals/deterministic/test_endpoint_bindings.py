"""Frozen configuration is provenance, independent of actual Attempt evidence."""

import json
import sqlite3
import threading
from dataclasses import replace

import httpx2 as httpx
import pytest

from agent_alfred import schema
from agent_alfred.candidates import project_models_page
from agent_alfred.clock import FakeClock
from agent_alfred.endpoint_factory import EndpointClientFactory
from agent_alfred.endpoint_resolution import EndpointRegistry
from agent_alfred.endpoints import ModelEndpoint, ModelRoute
from agent_alfred.evals.deterministic._web_runtime_test_helpers import (
    build_runtime_host,
)
from agent_alfred.evals.deterministic.test_model_settings_host import _host_with_store
from agent_alfred.model import ModelAssignment, ModelRef, ModelRequest
from agent_alfred.runtime.config import StoreBackedSnapshotProvider
from agent_alfred.runtime.host import SubmitRequest
from agent_alfred.runtime.model_settings import (
    Assignments,
    ModelSettingsStore,
    PinRecord,
)
from agent_alfred.settings import OPENCODE_API_KEY_ENV, Settings
from agent_alfred.settings_commands import assign, pin


def _binding_host(tmp_path):
    return _host_with_store(tmp_path, script=[
        '{"retrieve":false,"query":null,"reason_code":"arithmetic"}', "pong",
    ])


def test_store_capture_freezes_both_roles_and_hides_credentials(tmp_path):
    store = ModelSettingsStore(tmp_path / "model_settings.json")
    provider = StoreBackedSnapshotProvider(
        store, Settings(), environ={OPENCODE_API_KEY_ENV: "synthetic-secret-one"}
    )
    captured = provider.capture()
    binding = captured.primary_binding
    assert binding.endpoint_id == "opencode-go"
    assert binding.base_url == "https://opencode.ai/zen/go/v1"
    assert binding.origin == "builtin"
    assert binding.authentication_mode == "environment"
    assert captured.retrieval_gate_binding == binding
    assert captured.for_retrieval_gate().primary == ModelAssignment(
        "opencode-go", "deepseek-v4-flash", "openai"
    )
    assert "synthetic-secret-one" not in repr(captured)
    assert "synthetic-secret-one" not in repr(binding)
    provider.bind_environ({OPENCODE_API_KEY_ENV: "synthetic-secret-two"})
    newer = provider.capture()
    assert newer.primary_binding.effective_generation != binding.effective_generation
    assert binding.api_key == "synthetic-secret-one"
    assert newer.primary_binding.api_key == "synthetic-secret-two"
    provider.bind_environ({
        OPENCODE_API_KEY_ENV: "synthetic-secret-two",
        "OPENAI_API_KEY": "synthetic-auxiliary-key",
    })
    store.mutate(store.snapshot().revision, lambda current: assign(
        pin(current, endpoint_id="openai", model_id="Opaque-Case",
            wire_style_override="openai"),
        slot="retrieval_gate", endpoint_id="openai", model_id="Opaque-Case",
    ))
    auxiliary = provider.capture().for_retrieval_gate()
    assert auxiliary.endpoint_id == "openai"
    assert auxiliary.model_id == "Opaque-Case"
    assert auxiliary.primary_binding.endpoint_id == "openai"
    assert auxiliary.api_key == "synthetic-auxiliary-key"
    assert "synthetic-auxiliary-key" not in repr(auxiliary)


def test_sdk_factory_uses_frozen_destination_after_current_registry_changes(tmp_path):
    store = ModelSettingsStore(tmp_path / "model_settings.json")
    row = ModelEndpoint(
        "opencode-go", "https://first.invalid/prefix", OPENCODE_API_KEY_ENV,
        {"deepseek-v4-flash": ModelRoute("openai", "/chat/completions")},
    )
    provider = StoreBackedSnapshotProvider(
        store, Settings(), environ={OPENCODE_API_KEY_ENV: "synthetic-one"}
    )
    provider.bind_endpoint_registry(EndpointRegistry((row,)))
    captured = provider.capture()
    current = replace(row, base_url="https://second.invalid/other")
    seen = []

    def send(request):
        seen.append((str(request.url), request.headers.get("authorization")))
        return httpx.Response(200, json={
            "id": "offline", "choices": [{
                "message": {"content": "ok"}, "finish_reason": "stop",
            }],
        })

    with httpx.Client(transport=httpx.MockTransport(send)) as http:
        factory = EndpointClientFactory(
            clock=FakeClock(), endpoints=(current,), http_client=http
        )
        result = factory.create(captured).respond(ModelRequest(
            ModelRef("opencode-go", "deepseek-v4-flash"), None, (),
        ))
        factory.close()
    assert result.response.blocks[0].text == "ok"
    assert seen == [
        ("https://first.invalid/prefix/chat/completions", "Bearer synthetic-one")
    ]


def test_capture_candidates_and_assignment_use_the_same_injected_endpoint_set(tmp_path):
    registry = EndpointRegistry((ModelEndpoint(
        "injected", "https://offline.invalid/prefix", "SYNTHETIC_KEY",
        {"Opaque-Case": ModelRoute("anthropic", "/messages")},
    ),))
    store = ModelSettingsStore(tmp_path / "model_settings.json")
    snapshot = store.mutate(0, lambda current: replace(
        current, pins=current.pins + (PinRecord("injected", "Opaque-Case"),),
        assignments=Assignments(ModelRef("injected", "Opaque-Case")),
    ))
    rows = registry.rows(snapshot)
    provider = StoreBackedSnapshotProvider(
        store, Settings(), environ={"SYNTHETIC_KEY": "synthetic-route-key"}
    )
    provider.bind_endpoint_registry(registry)
    captured = provider.capture()
    projected = project_models_page(snapshot=snapshot, endpoints=rows, catalogs={})
    model = projected["endpoints"][0]["models"][0]
    assigned = assign(
        snapshot, slot="retrieval_gate", endpoint_id="injected", model_id="Opaque-Case",
        endpoints=rows,
    )
    assert captured.wire_style == model["wire_style"] == "anthropic"
    assert model["assignable"] is True
    assert assigned.assignments.retrieval_gate == ModelRef("injected", "Opaque-Case")


@pytest.mark.parametrize("change", ["settings", "environment"])
def test_configuration_changed_between_capture_and_reserve_is_not_admitted(
    tmp_path, monkeypatch, change,
):
    from agent_alfred.connections import CredentialOverlay

    host, store, provider = _binding_host(tmp_path)
    environment_file = tmp_path / ".env"
    environment_file.write_text(f"{OPENCODE_API_KEY_ENV}=synthetic-old\n")
    host._credentials = CredentialOverlay({}, str(environment_file))
    provider.bind_environ(host._credentials.values())
    prepared, resume = threading.Event(), threading.Event()
    original_capture = host._admission._capture_config

    def pause_after_capture(**options):
        captured = original_capture(**options)
        prepared.set()
        assert resume.wait(3)
        return captured

    monkeypatch.setattr(host._admission, "_capture_config", pause_after_capture)
    outcomes = []
    host.start()
    submitter = threading.Thread(
        target=lambda: outcomes.append(host.submit(SubmitRequest("old capture")))
    )
    try:
        submitter.start()
        assert prepared.wait(3)
        if change == "settings":
            _, refusal = host.execute_mutation(
                lambda: host.mutate_model_settings(
                    store.snapshot().revision, lambda s: s
                )
            )
        else:
            environment_file.write_text(f"{OPENCODE_API_KEY_ENV}=synthetic-new\n")
            _, refusal = host.execute_mutation(host.reread_dotenv)
        assert refusal is None
        resume.set()
        submitter.join(3)
        assert not submitter.is_alive()
        assert outcomes[0].kind == "admission_failed"
        assert host._conn.execute("SELECT count(*) FROM runs").fetchone() == (0,)
        assert host._factory.snapshots == []
        monkeypatch.setattr(host._admission, "_capture_config", original_capture)
        accepted = host.submit(SubmitRequest("fresh capture"))
        assert accepted.kind == "accepted"
        assert host.wait(accepted.run_id, timeout=3).outcome == "completed"
        if change == "environment":
            assert host._factory.snapshots[-1].api_key == "synthetic-new"
    finally:
        resume.set()
        submitter.join(3)
        assert host.close(timeout=3)


def test_bindings_commit_with_accepted_run_and_survive_recovery_and_trace_pruning(
    tmp_path,
):
    host, _, _ = _binding_host(tmp_path)
    host.start()
    restored = sqlite3.connect(":memory:", check_same_thread=False)
    recovered = None
    try:
        submitted = host.submit(SubmitRequest("offline CLI provenance", gateway="cli"))
        assert submitted.kind == "accepted"
        assert host.wait(submitted.run_id, timeout=3).outcome == "completed"
        before = host.read_run_evidence(
            submitted.run_id, trace_root=tmp_path / "traces"
        )
        assert before["endpoint_bindings_status"] == "available"
        primary = before["endpoint_bindings"]["primary"]
        assert (primary["endpoint_id"], primary["model_id"], primary["base_url"]) == (
            "opencode-go", "deepseek-v4-flash", "https://opencode.ai/zen/go/v1"
        )
        assert before["attempts"]
        schema.insert_accepted_run(
            host._conn, run_id="legacy", purpose="chat", session_id=None,
            gateway="cli", accepted_at="2026-10-25T00:00:00Z",
        )
        schema.record_trace_prune(
            host._conn, run_id=submitted.run_id,
            prune_requested_at="2026-10-25T01:00:00Z",
            absence_confirmed_at="2026-10-25T01:00:00Z", prune_reason="manual",
        )
        host._conn.commit()
        assert "sk-test-s2-secret" not in "\n".join(host._conn.iterdump())
        host._conn.backup(restored)
        recovered, _ = build_runtime_host(["unused"], conn=restored)
        recovered.recover()
        after = recovered.read_run_evidence(
            submitted.run_id, trace_root=tmp_path / "missing-traces"
        )
        assert after["endpoint_bindings"] == before["endpoint_bindings"]
        assert after["trace_status"] == "pruned"
        assert after["attempts"] == before["attempts"]
        legacy = recovered.read_run_evidence("legacy", trace_root=tmp_path)
        assert legacy["endpoint_bindings"] is None
        assert legacy["endpoint_bindings_status"] == "unknown"
    finally:
        assert host.close(timeout=3)
        if recovered is not None:
            assert recovered.close(timeout=3)
        restored.close()


def test_binding_storage_failure_rolls_back_session_and_never_executes(tmp_path):
    host, _, _ = _binding_host(tmp_path)
    host._conn.execute(
        "CREATE TRIGGER reject_bindings BEFORE UPDATE OF endpoint_bindings ON runs "
        "WHEN NEW.endpoint_bindings IS NOT NULL "
        "BEGIN SELECT RAISE(ABORT, 'controlled binding failure'); END"
    )
    host._conn.commit()
    host.start()
    try:
        refused = host.submit(SubmitRequest("must not execute"))
        assert refused.kind == "admission_failed"
        assert host._conn.execute("SELECT count(*) FROM runs").fetchone() == (0,)
        assert host._conn.execute("SELECT count(*) FROM sessions").fetchone() == (0,)
        assert host._factory._model.requests == []
    finally:
        assert host.close(timeout=3)


def test_capture_of_a_rolled_back_environment_cannot_be_admitted(tmp_path, monkeypatch):
    from agent_alfred.connections import CredentialOverlay

    host, _, provider = _binding_host(tmp_path)
    env_file = tmp_path / ".env"
    env_file.write_text(f"{OPENCODE_API_KEY_ENV}=synthetic-old\n")
    host._credentials = CredentialOverlay({}, str(env_file))
    provider.bind_environ(host._credentials.values())
    entered, allow_read = threading.Event(), threading.Event()
    read_done, reloaded = threading.Event(), threading.Event()
    original_capture = provider.capture
    transient = []

    def capture_candidate(**options):
        entered.set()
        assert allow_read.wait(3)
        value = original_capture(**options)
        transient.append(value.api_key)
        read_done.set()
        assert reloaded.wait(3)
        return value

    def fail_after_candidate_is_captured():
        allow_read.set()
        assert read_done.wait(3)
        raise RuntimeError("controlled application failure")

    monkeypatch.setattr(provider, "capture", capture_candidate)
    monkeypatch.setattr(
        host._factory, "invalidate_all", fail_after_candidate_is_captured,
        raising=False,
    )
    outcomes, reload_errors = [], []

    def reread():
        try:
            host.execute_mutation(host.reread_dotenv)
        except RuntimeError as error:
            reload_errors.append(str(error))
        finally:
            reloaded.set()

    submitter = threading.Thread(
        target=lambda: outcomes.append(host.submit(SubmitRequest("transient")))
    )
    reloader = threading.Thread(target=reread)
    host.start()
    try:
        submitter.start()
        assert entered.wait(3)
        env_file.write_text(f"{OPENCODE_API_KEY_ENV}=synthetic-candidate\n")
        reloader.start()
        reloader.join(3)
        submitter.join(3)
        assert not reloader.is_alive() and not submitter.is_alive()
        assert reload_errors == ["dotenv_reload_failed"]
        assert transient == ["synthetic-candidate"]
        assert original_capture().api_key == "synthetic-old"
        assert outcomes[0].kind == "admission_failed"
        assert host._conn.execute("SELECT count(*) FROM runs").fetchone() == (0,)
        assert host._factory.snapshots == []
    finally:
        allow_read.set()
        reloaded.set()
        submitter.join(3)
        if reloader.ident is not None:
            reloader.join(3)
        monkeypatch.delattr(host._factory, "invalidate_all")
        assert host.close(timeout=3)


def test_binding_redaction_failure_refuses_admission_before_execution(
    tmp_path, monkeypatch,
):
    host, _, _ = _binding_host(tmp_path)
    original = host._redactor.redact_jsonable

    def refuse_binding(value):
        if isinstance(value, dict) and "primary" in value and "schema_version" in value:
            raise ValueError("controlled binding redaction failure")
        return original(value)

    monkeypatch.setattr(host._redactor, "redact_jsonable", refuse_binding)
    host.start()
    try:
        refused = host.submit(SubmitRequest("unsafe provenance"))
        assert refused.kind == "admission_failed"
        assert host._conn.execute("SELECT count(*) FROM runs").fetchone() == (0,)
        assert host._factory.snapshots == []
    finally:
        assert host.close(timeout=3)


def test_binding_is_redacted_before_database_write_and_failure_is_unavailable(
    tmp_path, monkeypatch,
):
    host, _, provider = _binding_host(tmp_path)
    row = ModelEndpoint(
        "opencode-go", "https://example.invalid/sk-test-s2-secret",
        OPENCODE_API_KEY_ENV,
        {"deepseek-v4-flash": ModelRoute("openai", "/chat/completions")},
    )
    provider.bind_endpoint_registry(EndpointRegistry((row,)))
    host.start()
    try:
        accepted = host.submit(SubmitRequest("offline web provenance", gateway="web"))
        assert accepted.kind == "accepted"
        assert host.wait(accepted.run_id, timeout=3).outcome == "completed"
        stored = host._conn.execute(
            "SELECT endpoint_bindings FROM runs WHERE run_id=?", (accepted.run_id,)
        ).fetchone()[0]
        assert "sk-test-s2-secret" not in stored
        assert json.loads(stored)["primary"]["base_url"] != row.base_url

        def redact_failure(_value):
            raise ValueError("controlled redaction failure")

        monkeypatch.setattr(host._redactor, "redact_jsonable", redact_failure)
        unavailable = host.read_run_evidence(accepted.run_id, trace_root=tmp_path)
        assert unavailable["endpoint_bindings_status"] == "unavailable"
        assert unavailable["endpoint_bindings"] is None
    finally:
        assert host.close(timeout=3)
