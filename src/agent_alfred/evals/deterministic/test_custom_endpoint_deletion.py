"""Deletion uses the shared settings transaction and preserves old identities."""

import json
import os
import sqlite3
import stat
import threading
from dataclasses import replace
from decimal import Decimal

import pytest

from agent_alfred import schema
from agent_alfred.connections import CredentialOverlay
from agent_alfred.evals.deterministic._web_runtime_test_helpers import (
    build_runtime_host,
)
from agent_alfred.evals.deterministic.test_custom_endpoint_creation import create
from agent_alfred.evals.deterministic.test_model_settings_host import _host_with_store
from agent_alfred.gateway.web.api import DashboardApi
from agent_alfred.messages import TextBlock
from agent_alfred.model import (
    AttemptRecord,
    ModelAssignment,
    ModelRef,
    ModelResponse,
    ModelResult,
    ScriptedModel,
    ScriptedModelFactory,
    Usage,
)
from agent_alfred.runtime.host import SubmitRequest
from agent_alfred.runtime.model_settings import ModelSettingsStore
from agent_alfred.runtime.transport import VersionedTransportPool
from agent_alfred.settings import DEFAULT_ENDPOINT_ID, DEFAULT_MODEL_ID


def delete(api, endpoint_id, revision):
    return api.mutate_endpoints(
        {
            "op": "delete",
            "endpoint_id": endpoint_id,
            "expected_revision": revision,
        }
    )


def change(
    api, store, op, endpoint_id=DEFAULT_ENDPOINT_ID, model_id=DEFAULT_MODEL_ID, **extra
):
    result = api.mutate_settings(
        {
            "op": op,
            "expected_revision": store.snapshot().revision,
            "endpoint_id": endpoint_id,
            "model_id": model_id,
            **extra,
        }
    )
    assert result[0] == 200, result
    return result[1]


def test_delete_rechecks_pins_and_both_assignments_without_partial_changes(tmp_path):
    host, store, _ = _host_with_store(tmp_path)
    api = DashboardApi(facade=host)
    try:
        _, saved = create(api, authentication={"mode": "none"})
        identity = saved["endpoint_id"]
        assert saved["connections"]["endpoints"][-1]["deletion_blockers"] == []
        change(api, store, "pin", identity, "main", wire_style_override="openai")
        change(api, store, "pin", identity, "aux", wire_style_override="anthropic")
        change(api, store, "assign", identity, "main", slot="primary")
        change(api, store, "assign", identity, "aux", slot="retrieval_gate")
        before, raw = store.snapshot(), store._path.read_bytes()
        status, rejected = delete(api, identity, before.revision)
        assert status == 409 and rejected["code"] == "endpoint_in_use"
        assert rejected["deletion_blockers"] == [
            {"model_id": "main", "pinned": True, "assignment_slots": ["primary"]},
            {"model_id": "aux", "pinned": True, "assignment_slots": ["retrieval_gate"]},
        ]
        assert store.snapshot() == before and store._path.read_bytes() == raw
        row = api.connections()[1]["endpoints"][-1]
        assert row["deletion_blockers"] == rejected["deletion_blockers"]
        change(api, store, "assign", slot="primary")
        change(api, store, "assign", slot="retrieval_gate")
        # Unassigned pins still block, even when a client submits after its
        # earlier unreferenced Connections view.
        blocked = delete(api, identity, store.snapshot().revision)
        assert blocked[1]["deletion_blockers"][0]["assignment_slots"] == []
        change(api, store, "unpin", identity, "main")
        change(api, store, "unpin", identity, "aux")
        status, result = delete(api, identity, store.snapshot().revision)
        assert status == 200
        assert result["request_id"] is None
        assert result["save_state"] == "saved"
        assert result["application_state"] == "applied"
        assert all(
            row["endpoint_id"] != identity for row in result["connections"]["endpoints"]
        )
        assert store.snapshot().endpoint(identity) is None
        assert store.snapshot().deleted_endpoints[0].endpoint_id == identity
        assert store.snapshot().assignments.primary == ModelRef(
            DEFAULT_ENDPOINT_ID, DEFAULT_MODEL_ID
        )
        assert store.snapshot().assignments.retrieval_gate == ModelRef(
            DEFAULT_ENDPOINT_ID, DEFAULT_MODEL_ID
        )
    finally:
        host.close()


def test_delete_blocker_details_redact_credentials_and_fail_closed(
    tmp_path, monkeypatch
):
    secret = "synthetic-delete-credential-26"
    host, store, _ = _host_with_store(tmp_path, environ={"MY_CREDENTIAL": secret})
    api = DashboardApi(facade=host)
    try:
        identity = create(api)[1]["endpoint_id"]
        model_id = "echo-" + secret
        change(api, store, "pin", identity, model_id, wire_style_override="openai")
        change(
            api, store, "pin", identity, "public-model", wire_style_override="openai"
        )
        change(api, store, "assign", identity, model_id, slot="primary")
        before, raw = store.snapshot(), store._path.read_bytes()
        expected = [
            {"model_id": "echo-***", "pinned": True, "assignment_slots": ["primary"]},
            {"model_id": "public-model", "pinned": True, "assignment_slots": []},
        ]
        status, connections = api.connections()
        assert status == 200 and secret not in json.dumps(connections)
        assert connections["endpoints"][-1]["deletion_blockers"] == expected
        status, rejected = delete(api, identity, before.revision)
        assert status == 409 and secret not in json.dumps(rejected)
        assert rejected == {
            "code": "endpoint_in_use", "cause": None,
            "save_state": "not_saved", "application_state": "not_applied",
            "endpoint_id": identity, "deletion_blockers": expected,
        }

        def fail_redaction(_value):
            raise ValueError(secret)

        monkeypatch.setattr(host._redactor, "redact_jsonable", fail_redaction)
        status, closed = delete(api, identity, before.revision)
        assert status == 409
        assert closed == {
            "code": "endpoint_in_use", "cause": None,
            "save_state": "not_saved", "application_state": "not_applied",
        }
        assert store.snapshot() == before and store._path.read_bytes() == raw
        assert before.pins[-2].model_id == model_id
    finally:
        host.close()


def test_delete_run_gate_and_target_errors_remain_distinct(tmp_path):
    gate = threading.Event()
    model = ScriptedModel(
        [
            '{"retrieve":false,"query":null,"reason_code":"greeting"}',
            "pong",
        ],
        gate=gate,
    )
    host, store, _ = _host_with_store(
        tmp_path,
        factory=ScriptedModelFactory(model),
    )
    api = DashboardApi(facade=host)
    host.start()
    try:
        identity = create(api)[1]["endpoint_id"]
        accepted = host.submit(SubmitRequest("hold"))
        assert model.entered.wait(3)
        assert delete(api, identity, 1)[1]["code"] == "mutation_in_flight"
        gate.set()
        assert host.wait(accepted.run_id, timeout=3).outcome == "completed"
        assert delete(api, DEFAULT_ENDPOINT_ID, 1)[1]["code"] == "endpoint_readonly"
        assert delete(api, "custom-" + "0" * 32, 1)[0] == 404
        assert delete(api, identity, 0)[1]["cause"] == "stale_revision"
        assert delete(api, identity, 1)[0] == 200
        assert delete(api, identity, 2)[1]["code"] == "endpoint_deleted"
        assert store.snapshot().revision == 2
        assert "MY_CREDENTIAL" not in json.dumps(
            [row.__dict__ for row in store.snapshot().deleted_endpoints]
        )
    finally:
        gate.set()
        host.close()


@pytest.mark.parametrize("first", ["delete", "pin"])
def test_delete_and_pin_share_the_mutation_gate_and_no_race_creates_a_dangling_pin(
    tmp_path,
    monkeypatch,
    first,
):
    host, store, _ = _host_with_store(tmp_path)
    api = DashboardApi(facade=host)
    identity = create(api)[1]["endpoint_id"]
    entered, release = threading.Event(), threading.Event()
    original = store._write_atomic
    results = []

    def hold_write(*args):
        entered.set()
        assert release.wait(3)
        return original(*args)

    def operate(op, revision):
        if op == "delete":
            return delete(api, identity, revision)
        return api.mutate_settings(
            {
                "op": "pin",
                "endpoint_id": identity,
                "model_id": "racing-model",
                "wire_style_override": "openai",
                "expected_revision": revision,
            }
        )

    monkeypatch.setattr(store, "_write_atomic", hold_write)
    writer = threading.Thread(target=lambda: results.append(operate(first, 1)))
    second = "pin" if first == "delete" else "delete"
    try:
        writer.start()
        assert entered.wait(3)
        blocked = operate(second, 1)
        assert blocked[0] == 409 and blocked[1]["code"] == "mutation_in_flight"
        release.set()
        writer.join(3)
        assert not writer.is_alive() and results[0][0] == 200
        retry = operate(second, 2)
        assert retry[1]["code"] == (
            "endpoint_deleted" if first == "delete" else "endpoint_in_use"
        )
        assert bool(store.snapshot().pin(identity, "racing-model")) == (first == "pin")
        assert bool(store.snapshot().deleted_endpoints) == (first == "delete")
        assert ModelSettingsStore(store._path).load().status == "ok"
    finally:
        release.set()
        writer.join(3)
        host.close()


def test_tombstone_and_receipts_are_authoritative_across_restart_and_name_reuse(
    tmp_path,
    monkeypatch,
):
    host, store, _ = _host_with_store(tmp_path)
    try:
        api = DashboardApi(facade=host)
        identity = create(api)[1]["endpoint_id"]
        active = api.endpoint_receipt({"endpoint_id": identity})
        assert active[0] == 200 and active[1]["status"] == "active"
        assert active[1]["endpoint_revision"] == 1
        assert delete(api, identity, 1)[0] == 200
        tombstone = api.endpoint_receipt({"endpoint_id": identity})[1]
        assert tombstone["status"] == "deleted"
        assert tombstone["settings_revision"] == 2
        assert tombstone["deleted_at"] == "2026-08-28T12:00:00Z"
        assert not {
            "definition",
            "base_url",
            "authentication",
            "api_key",
            "fingerprint",
            "effective_generation",
        } & set(tombstone)
        # Even an ID generator collision cannot reclaim a tombstoned identity.
        from types import SimpleNamespace

        from agent_alfred.runtime import host as host_module

        generated = iter((identity.removeprefix("custom-"), "f" * 32))
        with monkeypatch.context() as patch:
            patch.setattr(
                host_module,
                "uuid",
                SimpleNamespace(uuid4=lambda: SimpleNamespace(hex=next(generated))),
            )
            status, replacement = create(api, "new-request", expected_revision=2)
            assert status == 200
        assert replacement["endpoint_id"] != identity
        assert (
            store.snapshot().pin(replacement["endpoint_id"], DEFAULT_MODEL_ID) is None
        )
        raw = json.loads(store._path.read_bytes())
        assert set(raw["deleted_endpoints"][0]) == {
            "endpoint_id",
            "endpoint_revision",
            "display_name",
            "deleted_at",
        }
        assert len(raw["create_receipts"]) == 2
        assert create(api)[1]["code"] == "endpoint_deleted"
        assert store.snapshot().revision == 3
    finally:
        host.close()
    reopened, store, _ = _host_with_store(tmp_path)
    try:
        api = DashboardApi(facade=reopened)
        assert api.endpoint_receipt({"endpoint_id": identity})[1] == tombstone | {
            "settings_revision": 3,
        }
        assert (
            api.endpoint_receipt({"request_id": "create-once"})[1]["status"]
            == "deleted"
        )
        assert (
            api.endpoint_receipt({"request_id": "new-request"})[1]["status"] == "active"
        )
        assert (
            api.endpoint_receipt({"request_id": "absent"})[1]["status"] == "not_found"
        )
        missing = api.endpoint_receipt({"endpoint_id": "custom-" + "0" * 32})
        assert missing[0] == 200 and missing[1]["status"] == "not_found"
        assert create(api)[0] == 410
        assert delete(api, identity, 3)[0] == 410
        for params in [
            {},
            {"endpoint_id": []},
            {"endpoint_id": DEFAULT_ENDPOINT_ID},
            {"endpoint_id": identity, "request_id": "create-once"},
        ]:
            assert api.endpoint_receipt(params)[0] == 400
        change(
            api,
            store,
            "pin",
            replacement["endpoint_id"],
            "new",
            wire_style_override="openai",
        )
        unknown_pin = api.mutate_settings(
            {
                "op": "pin",
                "endpoint_id": identity,
                "model_id": "new",
                "wire_style_override": "openai",
                "expected_revision": 4,
            }
        )
        assert unknown_pin[0] == 410
    finally:
        reopened.close()


def test_external_file_change_refuses_delete_and_identity_read_does_not_claim_absence(
    tmp_path,
):
    host, store, _ = _host_with_store(tmp_path)
    try:
        api = DashboardApi(facade=host)
        identity = create(api)[1]["endpoint_id"]
        modified = json.loads(store._path.read_bytes())
        modified["pins"][0]["display_name"] = "external"
        store._path.write_text(json.dumps(modified))
        raw = store._path.read_bytes()
        status, rejected = delete(api, identity, 1)
        assert status == 409 and rejected["cause"] == "external_change"
        status, result = api.endpoint_receipt({"endpoint_id": identity})
        assert status == 503 and result["code"] == "endpoint_identity_unavailable"
        assert result["cause"] == "external_change" and "status" not in result
        assert store._path.read_bytes() == raw
        assert store.snapshot().endpoint(identity) is not None
    finally:
        host.close()


@pytest.mark.parametrize(
    "boundary,save_state", [("file", "not_saved"), ("directory", "unknown")]
)
def test_failed_delete_never_publishes_a_false_tombstone_or_allows_blind_retry(
    tmp_path,
    monkeypatch,
    boundary,
    save_state,
):
    from agent_alfred import atomic_config

    host, store, _ = _host_with_store(tmp_path)
    real = os.fsync
    try:
        api = DashboardApi(facade=host)
        identity = create(api)[1]["endpoint_id"]
        before = store._path.read_bytes()

        def fail(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode) == (boundary == "directory"):
                raise OSError("controlled sync failure")
            return real(fd)

        monkeypatch.setattr(atomic_config.os, "fsync", fail)
        status, result = delete(api, identity, 1)
        assert status == 503 and result["save_state"] == save_state
        assert store.snapshot().endpoint(identity) is not None
        if boundary == "file":
            assert store._path.read_bytes() == before
            assert (
                api.endpoint_receipt({"endpoint_id": identity})[1]["status"] == "active"
            )
        else:
            assert store.snapshot().status == "settings_write_uncertain"
            assert api.endpoint_receipt({"endpoint_id": identity})[0] == 503
            assert delete(api, identity, 1)[1]["save_state"] == "unknown"
            restored = ModelSettingsStore(store._path).load()
            assert restored.endpoint(identity) is None
            assert restored.deleted_endpoints[0].endpoint_id == identity
    finally:
        monkeypatch.setattr(atomic_config.os, "fsync", real)
        host.close()


def test_delete_evicts_only_its_clients_and_epochs_and_keeps_failed_cleanup_reachable(
    tmp_path,
):
    class Client:
        fail = False
        closes = 0

        def close(self):
            self.closes += 1
            if self.fail:
                raise OSError("controlled unfinished close")

    pool = VersionedTransportPool(lambda _: Client(), close=lambda c: c.close())

    class Factory(ScriptedModelFactory):
        transport_pool = pool

        def invalidate_endpoint(self, endpoint_id):
            pool.discard(endpoint_id)

    host, store, provider = _host_with_store(
        tmp_path,
        factory=Factory(ScriptedModel(["unused"])),
        environ={"MY_CREDENTIAL": "synthetic-shared-secret"},
    )
    env_file = tmp_path / ".env"
    env_file.write_text("MY_CREDENTIAL=synthetic-shared-secret\nOTHER=kept\n")
    host._credentials = CredentialOverlay({}, str(env_file))
    original = env_file.read_bytes()
    api = DashboardApi(facade=host)
    try:
        first = create(api)[1]["endpoint_id"]
        second = create(api, "namesake", 1)[1]["endpoint_id"]

        def captured(identity):
            binding = host._endpoint_registry.resolve(
                identity, host._credentials.values(), settings_snapshot=store.snapshot()
            )
            return replace(
                provider.capture(),
                primary=ModelAssignment(identity, "same", "openai"),
                primary_binding=binding,
                api_key=binding.api_key,
            )

        a, b = captured(first), captured(second)
        ca, cb = pool.client_for(a), pool.client_for(b)
        for identity in (first, second):
            pool.store_catalog(identity, {"price": "independent"})
            pool.store_observation(identity, {"state": "connected"})
        epoch = pool.catalog_epoch(first)
        ca.fail = True
        status, failed = delete(api, first, 2)
        assert status == 503 and failed["save_state"] == "saved"
        assert failed["application_state"] == "not_applied"
        assert api.endpoint_receipt({"endpoint_id": first})[1]["status"] == "deleted"
        assert pool.cached_catalog(first) is None
        assert pool.cached_observation(first) is None
        pool.store_catalog(first, {"price": "late"}, epoch=epoch)
        assert pool.cached_catalog(first) is None
        assert pool.client_for(b) is cb and cb.closes == 0
        assert pool.cached_catalog(second) == {"price": "independent"}
        assert pool.cached_observation(second) == {"state": "connected"}
        assert b.api_key == "synthetic-shared-secret"
        assert env_file.read_bytes() == original
        assert host._redactor.redact_text("synthetic-shared-secret") == "***"
        ca.fail = False
        assert api.reread_env()[0] == 200
        assert ca.closes == 2  # The surviving pool still owns the failed close.
        assert cb.closes == 0
        assert (
            api.endpoint_receipt({"endpoint_id": first})[1]["application_state"]
            == "applied"
        )
    finally:
        pool.close()
        host.close()


def test_deleted_recreated_name_cannot_rewrite_run_attempt_token_or_fixed_cost(
    tmp_path,
):
    host, store, _ = _host_with_store(tmp_path)
    api = DashboardApi(facade=host)
    restored = sqlite3.connect(":memory:", check_same_thread=False)
    recovered = None
    host.start()
    try:
        identity = create(api, authentication={"mode": "none"})[1]["endpoint_id"]
        change(api, store, "pin", identity, "opaque", wire_style_override="openai")
        change(api, store, "assign", identity, "opaque", slot="primary")
        host._factory._model = ScriptedModel(
            [
                '{"retrieve":false,"query":null,"reason_code":"greeting"}',
                ModelResult(
                    (
                        AttemptRecord(
                            "actual-offline",
                            False,
                            "committed",
                            Usage(
                                uncached_input_tokens=1000,
                                output_tokens=2000,
                                endpoint_reported_cost_usd=Decimal("1.25"),
                            ),
                            model=ModelRef(identity, "opaque"),
                        ),
                    ),
                    ModelResponse(
                        (TextBlock("done"),), "end_turn", ModelRef(identity, "opaque")
                    ),
                    None,
                ),
            ]
        )
        submitted = host.submit(SubmitRequest("frozen history"))
        assert host.wait(submitted.run_id, timeout=3).outcome == "completed"
        before = host.read_run_evidence(submitted.run_id, trace_root=tmp_path)
        accounting = host.accounting_snapshot({"range": "all", "timezone": "UTC"})
        fixed = host.accounting_detail(accounting["snapshot_id"], submitted.run_id)
        assert fixed["summary"]["exact_usd"] == "1.25"
        assert before["attempts"][1]["usage"]["output_tokens"] == 2000
        bindings = json.loads(
            host._conn.execute(
                "SELECT endpoint_bindings FROM runs WHERE run_id=?", (submitted.run_id,)
            ).fetchone()[0]
        )
        schema.insert_accepted_run(
            host._conn,
            run_id="interrupted-source",
            purpose="chat",
            session_id=None,
            gateway="web",
            accepted_at="2026-10-25T00:00:00Z",
        )
        host._conn.execute(
            "UPDATE runs SET endpoint_bindings=? WHERE run_id=?",
            (json.dumps(bindings), "interrupted-source"),
        )
        schema.insert_accepted_run(
            host._conn,
            run_id="legacy",
            purpose="chat",
            session_id=None,
            gateway="web",
            accepted_at="2026-10-25T00:00:00Z",
        )
        host._conn.commit()
        change(api, store, "assign", slot="primary")
        change(api, store, "unpin", identity, "opaque")
        assert delete(api, identity, store.snapshot().revision)[0] == 200
        second = create(api, "rebuilt-name", store.snapshot().revision)[1][
            "endpoint_id"
        ]
        assert second != identity
        after = host.read_run_evidence(submitted.run_id, trace_root=tmp_path)
        assert after["endpoint_bindings"] == before["endpoint_bindings"]
        assert after["attempts"] == before["attempts"]
        assert (
            host.accounting_detail(accounting["snapshot_id"], submitted.run_id) == fixed
        )
        host._conn.backup(restored)
        recovered, _ = build_runtime_host(["unused"], conn=restored)
        recovered.recover()
        interrupted = recovered.read_run_evidence(
            "interrupted-source", trace_root=tmp_path
        )
        assert interrupted["endpoint_bindings"] == before["endpoint_bindings"]
        assert (
            recovered.read_run_evidence("legacy", trace_root=tmp_path)[
                "endpoint_bindings_status"
            ]
            == "unknown"
        )
        assert (
            recovered.read_run_evidence(submitted.run_id, trace_root=tmp_path)[
                "attempts"
            ]
            == before["attempts"]
        )
    finally:
        host.close()
        if recovered:
            recovered.close()
        restored.close()
