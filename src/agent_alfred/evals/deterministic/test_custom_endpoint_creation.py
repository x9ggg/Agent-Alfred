"""Connections creation is durable, idempotent, local and fail-closed (#153)."""

import json
import os
import stat
from dataclasses import replace

import pytest

from agent_alfred.evals.deterministic.test_model_settings_host import _host_with_store
from agent_alfred.gateway.web.api import DashboardApi
from agent_alfred.model import ScriptedModel, ScriptedModelFactory
from agent_alfred.runtime.host import SubmitRequest
from agent_alfred.runtime.model_settings import ModelSettingsStore
from agent_alfred.runtime.transport import VersionedTransportPool
from agent_alfred.settings import DEFAULT_ENDPOINT_ID, DEFAULT_MODEL_ID


def definition(**changes):
    return {
        "display_name": "我的服务",
        "base_url_source": {"mode": "literal", "url": "https://models.example/v1"},
        "authentication": {"mode": "environment", "variable": "MY_CREDENTIAL"},
        "catalog_kind": "disabled",
        **changes,
    }


def create(api, request_id="create-once", expected_revision=0, **changes):
    return api.mutate_endpoints(
        {
            "op": "create",
            "expected_revision": expected_revision,
            "request_id": request_id,
            "definition": definition(**changes),
        }
    )


def aggregation_request(session_id="session"):
    from agent_alfred.aggregation import AggregationRequest

    return SubmitRequest(
        message="blocked",
        purpose="aggregation",
        session_id=session_id,
        aggregation=AggregationRequest(session_id, "blocked", "", ()),
    )


def test_schema_one_is_read_only_until_first_successful_change(tmp_path):
    path = tmp_path / "model_settings.json"
    legacy = {
        "schema_version": 1,
        "revision": 9,
        "pins": [
            {
                "endpoint_id": "gone",
                "model_id": "Opaque/ID",
                "wire_style_override": "openai",
                "price_override": {"output": "0"},
            }
        ],
        "assignments": {
            "primary": {"endpoint_id": "gone", "model_id": "Opaque/ID"},
            "retrieval_gate": None,
        },
    }
    original = json.dumps(legacy).encode()
    path.write_bytes(original)
    store = ModelSettingsStore(path)
    old = store.load()
    assert old.schema_version == 1 and old.revision == 9
    assert old.custom_endpoints == old.deleted_endpoints == old.create_receipts == ()
    assert path.read_bytes() == original
    written = store.mutate(9, lambda snapshot: snapshot)
    assert written.schema_version == 2 and written.revision == 10
    restored = ModelSettingsStore(path).load()
    assert restored.pins == old.pins and restored.assignments == old.assignments
    assert stat.S_IMODE(path.stat().st_mode) == 0o600


def test_creation_replay_uses_persisted_identity_and_not_expected_revision(tmp_path):
    host, store, provider = _host_with_store(
        tmp_path, environ={"MY_CREDENTIAL": "custom-credential-aaaa"}
    )
    api = DashboardApi(facade=host)
    host.start()
    try:
        status, first = create(api)
        assert status == 200
        assert (
            first["save_state"] == "saved" and first["application_state"] == "applied"
        )
        identity = first["endpoint_id"]
        assert identity.startswith("custom-")
        assert (
            first["connections"]["settings_revision"] == first["settings_revision"] == 1
        )
        replay_status, replay = create(api)
        assert replay_status == 200 and replay["endpoint_id"] == identity
        assert replay["settings_revision"] == 1
        status, conflict = create(api, display_name="另一项定义")
        assert status == 409 and conflict["code"] == "create_request_conflict"
        status, second = create(api, request_id="another-purpose", expected_revision=1)
        assert status == 200 and second["endpoint_id"] != identity
        assert len(store.snapshot().custom_endpoints) == 2
        assert "custom-credential-aaaa" not in json.dumps(first)
        assert "custom-credential-aaaa" not in store._path.read_text()
        binding = host._endpoint_registry.resolve(
            identity, provider._environ, settings_snapshot=store.snapshot()
        )
        assert "custom-credential-aaaa" not in repr(binding)
    finally:
        host.close()
    reopened, reopened_store, _ = _host_with_store(tmp_path)
    try:
        result = DashboardApi(facade=reopened).endpoint_receipt(
            {"request_id": "create-once"}
        )
        assert result[0] == 200 and result[1]["status"] == "active"
        assert result[1]["endpoint_id"] == identity
        assert reopened_store.snapshot().revision == 2
    finally:
        reopened.close()


@pytest.mark.parametrize(
    "change",
    [
        {"api_key": "must-never-be-accepted"},
        {"display_name": "  "},
        {
            "base_url_source": {
                "mode": "literal",
                "url": "https://models.example",
                "variable": "X",
            }
        },
        {"base_url_source": {"mode": "environment", "variable": "${X}"}},
        {
            "base_url_source": {
                "mode": "literal",
                "url": "https://user:pass@models.example",
            }
        },
        {"authentication": {"mode": "none", "variable": "MY_CREDENTIAL"}},
        {
            "authentication": {
                "mode": "environment",
                "variable": "MY_KEY",
                "api_key": "secret",
            }
        },
        {"catalog_kind": []},
        {"catalog_kind": {}},
    ],
)
def test_definition_rejects_mutually_exclusive_and_undeclared_fields(tmp_path, change):
    host, store, _ = _host_with_store(tmp_path)
    try:
        status, body = create(DashboardApi(facade=host), **change)
        assert status == 400 and body["code"] == "invalid_endpoint_definition"
        assert not store._path.exists() and store.snapshot().revision == 0
        assert "must-never-be-accepted" not in json.dumps(body)
    finally:
        host.close()


@pytest.mark.parametrize("source_mode", ["literal", "environment"])
@pytest.mark.parametrize(
    "hostname,wire_hostname",
    [("faß.invalid", "xn--fa-hia.invalid"), ("ς.invalid", "xn--3xa.invalid")],
)
def test_custom_address_keeps_the_declared_international_hostname(
    tmp_path, source_mode, hostname, wire_hostname
):
    address = f"https://{hostname}/tenant%2F"
    expected = f"https://{wire_hostname}/tenant%2F"
    host, store, _ = _host_with_store(
        tmp_path, environ={"CUSTOM_ADDRESS": address}
    )
    source = (
        {"mode": "literal", "url": address}
        if source_mode == "literal"
        else {"mode": "environment", "variable": "CUSTOM_ADDRESS"}
    )
    try:
        api = DashboardApi(facade=host)
        status, saved = create(
            api, base_url_source=source, authentication={"mode": "none"}
        )
        assert status == 200
        row = saved["connections"]["endpoints"][-1]
        assert row["configured"] and row["base_url"] == expected
        persisted = store.snapshot().endpoint(saved["endpoint_id"])
        if source_mode == "literal":
            assert persisted.definition.base_url_source.url == expected
            # The equivalent ASCII spelling is the same normalized declaration,
            # rather than another destination hidden behind the same request ID.
            status, replay = create(
                api, base_url_source={"mode": "literal", "url": expected},
                authentication={"mode": "none"},
            )
            assert status == 200 and replay["endpoint_id"] == saved["endpoint_id"]
        else:
            assert persisted.definition.base_url_source.public() == source
    finally:
        host.close()


@pytest.mark.parametrize("hostname", ["a" * 64 + ".invalid", "models.invalid.."])
def test_custom_address_rejects_invalid_dns_labels(hostname):
    from agent_alfred.endpoint_definitions import (
        InvalidEndpointDefinition,
        parse_definition,
    )

    with pytest.raises(InvalidEndpointDefinition):
        parse_definition(definition(base_url_source={
            "mode": "literal", "url": f"https://{hostname}/v1",
        }))


@pytest.mark.parametrize("hostname", ["☃.invalid", "e\u0301.invalid"])
def test_invalid_international_hostname_is_a_safe_configuration_error(
    tmp_path, hostname
):
    import traceback

    from agent_alfred.endpoint_definitions import (
        InvalidEndpointDefinition,
        parse_definition,
    )

    address = f"https://{hostname}/tenant%2F"
    source = {"mode": "literal", "url": address}
    with pytest.raises(InvalidEndpointDefinition) as raised:
        parse_definition(definition(base_url_source=source))
    assert raised.value.field == "base_url_source"
    assert hostname not in "".join(traceback.format_exception(raised.value))
    host, store, _ = _host_with_store(
        tmp_path, environ={"INVALID_ADDRESS": address}
    )
    try:
        api = DashboardApi(facade=host)
        status, refused = create(api, base_url_source=source)
        assert status == 400 and refused["code"] == "invalid_endpoint_definition"
        assert not store._path.exists()
        status, saved = create(
            api, base_url_source={"mode": "environment", "variable": "INVALID_ADDRESS"},
            authentication={"mode": "none"},
        )
        assert status == 200
        row = saved["connections"]["endpoints"][-1]
        assert not row["configured"] and row["base_url"] is None
        assert row["configuration_issue"] == "base_url_invalid"
        assert hostname not in json.dumps([refused, saved], ensure_ascii=False)
        assert hostname not in store._path.read_text()
    finally:
        host.close()


def test_sources_configuration_and_credentials_are_distinct_safe_facts(tmp_path):
    secret = "arbitrary-credential-qqqq"
    invalid = "https://user:" + secret + "@models.example/?secret=" + secret
    host, store, _ = _host_with_store(
        tmp_path, environ={"ARBITRARY_NAME": secret, "BAD_ADDRESS": invalid}
    )
    api = DashboardApi(facade=host)
    try:
        _, missing = create(
            api, base_url_source={"mode": "environment", "variable": "MISSING_ADDRESS"}
        )
        row = missing["connections"]["endpoints"][-1]
        assert row["origin"] == "custom" and not row["configured"]
        assert (
            row["configuration_issue"] == "base_url_missing" and row["base_url"] is None
        )
        _, invalid_result = create(
            api,
            request_id="invalid-value",
            expected_revision=1,
            base_url_source={"mode": "environment", "variable": "BAD_ADDRESS"},
            authentication={"mode": "environment", "variable": "ARBITRARY_NAME"},
        )
        invalid_row = invalid_result["connections"]["endpoints"][-1]
        assert invalid_row["configuration_issue"] == "base_url_invalid"
        assert invalid_row["base_url"] is None
        _, no_key = create(
            api,
            request_id="without-key",
            expected_revision=2,
            authentication={"mode": "none"},
        )
        row = no_key["connections"]["endpoints"][-1]
        assert row["configured"] is True and row["key"]["configured"] is False
        assert row["observation"]["state"] == "configured_untested"
        assert row["catalog"]["enabled"] is False
        assert invalid not in json.dumps(api.connections())
        assert secret not in json.dumps(api.connections())
        assert host._redactor.redact_text("before " + secret) == "before ***"
        assert invalid not in store._path.read_text()
    finally:
        host.close()


def test_creation_and_receipt_reads_never_schedule_models_or_catalogs(tmp_path):
    import httpx2

    from agent_alfred.custom_catalog import CheckedCatalogTransport

    calls = []

    class Factory(ScriptedModelFactory):
        transport_pool = VersionedTransportPool(lambda snapshot: snapshot)

        def create(self, snapshot):
            calls.append("model")
            return super().create(snapshot)

    class Catalog:
        def get(self, *args, **kwargs):
            calls.append("catalog")
            raise AssertionError("creation must be pure configuration")

    host, store, _ = _host_with_store(
        tmp_path,
        factory=Factory(ScriptedModel([])),
        environ={"MY_CREDENTIAL": "custom-credential"},
    )
    host._catalog_transport = Catalog()

    def unexpected_custom(request):
        calls.append("custom_catalog")
        raise AssertionError("creation must be pure configuration")

    host._custom_catalog_transport = CheckedCatalogTransport(
        mock_transport=httpx2.MockTransport(unexpected_custom)
    )
    api = DashboardApi(facade=host)
    try:
        status, saved = create(api, catalog_kind="openai")
        assert status == 200
        identity = saved["endpoint_id"]
        assert (
            api.endpoint_receipt({"request_id": "create-once"})[1]["status"] == "active"
        )
        host.connections()
        from agent_alfred.catalog import list_models

        endpoint = next(
            row for row in host._endpoint_rows() if row.endpoint_id == identity
        )
        list_models(
            endpoint,
            api_key="custom-credential",
            transport=Catalog(),
            clock=host._clock,
            pool=host._factory.transport_pool,
            refresh=True,
        )
        assert calls == []
    finally:
        host.close()


def test_uncertain_settings_during_aggregation_capture_cannot_use_fallback(
    tmp_path,
    monkeypatch,
):
    from agent_alfred import atomic_config
    from agent_alfred.runtime.model_settings import ModelSettingsError

    host, store, provider = _host_with_store(tmp_path)
    api = DashboardApi(facade=host)
    real = os.fsync

    def fail_directory(fd):
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            raise OSError("injected directory sync failure")
        return real(fd)

    def capture(**options):
        monkeypatch.setattr(atomic_config.os, "fsync", fail_directory)
        try:
            assert create(api)[1]["save_state"] == "unknown"
        finally:
            monkeypatch.setattr(atomic_config.os, "fsync", real)
        raise ModelSettingsError("settings_write_uncertain")

    host.start()
    try:
        session_id = host.create_session()
        monkeypatch.setattr(provider, "capture", capture)
        # The first observe is admissible. The aggregation capture exception
        # deliberately reaches the existing UnavailableModel fallback, whose
        # snapshot has no admission token. Reserve must still refuse.
        assert host.submit(aggregation_request(session_id)).kind == "admission_failed"
        assert store.snapshot().status == "settings_write_uncertain"
        assert host.snapshot().active_run is None
    finally:
        host.close()


@pytest.mark.parametrize("boundary", ["writer", "store"])
def test_lost_durable_return_edge_cannot_publish_an_applied_configuration(
    tmp_path,
    monkeypatch,
    boundary,
):
    host, store, _ = _host_with_store(tmp_path)
    api = DashboardApi(facade=host)
    method = "_write_atomic" if boundary == "writer" else "mutate"
    original = getattr(store, method)

    def lost_return(*args, **kwargs):
        original(*args, **kwargs)
        raise KeyboardInterrupt("lost durable result")

    host.start()
    try:
        monkeypatch.setattr(store, method, lost_return)
        with pytest.raises(KeyboardInterrupt):
            create(api)
        assert api.connections()[1]["endpoint_application_state"] == "unknown"
        assert all(
            row["application_state"] == "unknown"
            for row in api.connections()[1]["endpoints"]
        )
        assert (
            host.submit(SubmitRequest(message="must not use old config")).kind
            == "admission_failed"
        )
        assert host.submit(aggregation_request()).kind == "admission_failed"
        restored = ModelSettingsStore(store._path).load()
        assert restored.status == "ok" and restored.revision == 1
        assert restored.receipt("create-once") is not None
    finally:
        host.close()


def test_deleted_identity_and_creation_receipt_survive_restart_without_revival(
    tmp_path,
):
    from agent_alfred.endpoint_definitions import DeletedEndpoint

    host, store, _ = _host_with_store(tmp_path)
    try:
        api = DashboardApi(facade=host)
        _, saved = create(api)
        identity = saved["endpoint_id"]
        store.mutate(
            1,
            lambda snapshot: replace(
                snapshot,
                custom_endpoints=(),
                deleted_endpoints=(
                    DeletedEndpoint(identity, 1, "我的服务", "2026-10-25T00:00:00Z"),
                ),
            ),
        )
    finally:
        host.close()
    reopened, store, _ = _host_with_store(tmp_path)
    try:
        api = DashboardApi(facade=reopened)
        receipt = api.endpoint_receipt({"request_id": "create-once"})
        assert receipt[0] == 200 and receipt[1]["status"] == "deleted"
        assert receipt[1]["endpoint_id"] == identity
        replay = create(api)
        assert replay[0] == 410 and replay[1]["code"] == "endpoint_deleted"
        assert (
            store.snapshot().revision == 2 and store.snapshot().custom_endpoints == ()
        )
    finally:
        reopened.close()


def test_legacy_unknown_endpoint_refs_stay_visible_but_cannot_be_assigned_or_called(
    tmp_path,
):
    from agent_alfred.model import ModelRef
    from agent_alfred.runtime.model_settings import Assignments, PinRecord

    host, store, _ = _host_with_store(tmp_path)
    store.mutate(
        0,
        lambda snapshot: replace(
            snapshot,
            pins=snapshot.pins
            + (
                PinRecord("gone", "one", "openai"),
                PinRecord("gone", "two", "anthropic"),
            ),
            assignments=Assignments(primary=ModelRef("gone", "one")),
        ),
    )
    host.start()
    try:
        group = next(
            row for row in host.models()["endpoints"] if row["endpoint_id"] == "gone"
        )
        assert len(group["models"]) == 2
        assert all(not row["assignable"] for row in group["models"])
        assert all(row["disable_code"] == "unknown_endpoint" for row in group["models"])
        assert (
            host.submit(SubmitRequest(message="no fallback")).kind == "admission_failed"
        )
        status, body = DashboardApi(facade=host).mutate_settings(
            {
                "op": "pin",
                "expected_revision": 1,
                "endpoint_id": "gone",
                "model_id": "new",
            }
        )
        assert status == 404 and body["code"] == "unknown_endpoint"
    finally:
        host.close()


@pytest.mark.parametrize(
    "where,save_state", [("file", "not_saved"), ("directory", "unknown")]
)
def test_write_failure_preserves_or_blocks_snapshot_and_all_write_doors(
    tmp_path,
    monkeypatch,
    where,
    save_state,
):
    from agent_alfred import atomic_config

    host, store, _ = _host_with_store(tmp_path)
    api = DashboardApi(facade=host)
    real = os.fsync

    def fail(fd):
        directory = stat.S_ISDIR(os.fstat(fd).st_mode)
        if directory == (where == "directory"):
            raise OSError("injected safe fsync failure")
        return real(fd)

    host.start()
    try:
        monkeypatch.setattr(atomic_config.os, "fsync", fail)
        status, error = create(api)
        assert status == 503 and error["code"] == "settings_write_failed"
        assert error["save_state"] == save_state
        assert (
            store.snapshot().revision == 0 and store.snapshot().custom_endpoints == ()
        )
        if where == "file":
            assert not store._path.exists()
            assert store.snapshot().status == "ok"
        else:
            assert store._path.exists()
            assert store.snapshot().status == "settings_write_uncertain"
            assert api.connections()[1]["endpoint_application_state"] == "unknown"
            assert api.endpoint_receipt({"request_id": "create-once"})[0] == 503
            assert create(api, request_id="next")[1]["save_state"] == "unknown"
            status, legacy = api.mutate_settings(
                {
                    "op": "pin",
                    "expected_revision": 0,
                    "endpoint_id": DEFAULT_ENDPOINT_ID,
                    "model_id": "another",
                }
            )
            assert status == 503 and legacy["code"] == "settings_write_uncertain"
            assert (
                host.submit(SubmitRequest(message="hello")).kind == "admission_failed"
            )
            assert host.submit(aggregation_request()).kind == "admission_failed"
            authoritative = ModelSettingsStore(store._path).load()
            assert authoritative.status == "ok" and authoritative.revision == 1
            assert authoritative.receipt("create-once") is not None
    finally:
        monkeypatch.setattr(atomic_config.os, "fsync", real)
        host.close()


def test_saved_but_failed_application_is_targeted_and_restart_is_authoritative(
    tmp_path,
):
    class Factory(ScriptedModelFactory):
        def invalidate_endpoint(self, endpoint_id):
            if endpoint_id.startswith("custom-"):
                raise OSError("resource close pending")

    host, store, _ = _host_with_store(
        tmp_path, factory=Factory(ScriptedModel(["pong"]))
    )
    host.start()
    try:
        api = DashboardApi(facade=host)
        status, error = create(api)
        assert status == 503 and error["code"] == "configuration_not_applied"
        assert (
            error["save_state"] == "saved"
            and error["application_state"] == "not_applied"
        )
        assert store.snapshot().revision == 1
        assert (
            api.connections()[1]["endpoints"][-1]["application_state"] == "not_applied"
        )
        replay_status, replay = create(api)
        assert replay_status == 200 and replay["application_state"] == "not_applied"
        assert replay["settings_revision"] == 1
        # Creating the unrelated custom endpoint does not suspend a healthy
        # builtin assignment, even when custom resource application failed.
        submitted = host.submit(SubmitRequest(message="still builtin"))
        assert submitted.kind == "accepted"
        host.wait(submitted.run_id)
    finally:
        host.close()


def test_conflicts_and_unreadable_receipts_are_not_negative_execution_evidence(
    tmp_path,
):
    host, store, _ = _host_with_store(tmp_path)
    api = DashboardApi(facade=host)
    try:
        assert create(api)[0] == 200
        assert create(api, request_id="stale")[1]["cause"] == "stale_revision"
        absent = api.endpoint_receipt({"request_id": "not-yet-completed"})
        assert absent[0] == 200 and absent[1]["status"] == "not_found"
        tampered = json.loads(store._path.read_text())
        tampered["pins"][0]["display_name"] = "external"
        store._path.write_text(json.dumps(tampered))
        outside = store._path.read_bytes()
        conflict = create(api, request_id="disk-change", expected_revision=1)
        assert conflict[0] == 409 and conflict[1]["cause"] == "external_change"
        unavailable = api.endpoint_receipt({"request_id": "not-yet-completed"})
        assert (
            unavailable[0] == 503
            and unavailable[1]["code"] == "create_receipt_unavailable"
        )
        assert store._path.read_bytes() == outside
    finally:
        host.close()


@pytest.mark.parametrize(
    "collection,record",
    [
        (
            "create_receipts",
            {
                "request_id": [],
                "definition_fingerprint": "a" * 64,
                "endpoint_id": "custom-" + "a" * 32,
            },
        ),
        (
            "deleted_endpoints",
            {
                "endpoint_id": {},
                "endpoint_revision": 1,
                "display_name": "old",
                "deleted_at": "2026-10-25T00:00:00Z",
            },
        ),
    ],
)
def test_malformed_schema_two_remains_invalid_and_preserves_bytes(
    tmp_path, collection, record
):
    path = tmp_path / "model_settings.json"
    payload = {
        "schema_version": 2,
        "revision": 1,
        "pins": [{"endpoint_id": DEFAULT_ENDPOINT_ID, "model_id": DEFAULT_MODEL_ID}],
        "assignments": {
            "primary": {
                "endpoint_id": DEFAULT_ENDPOINT_ID,
                "model_id": DEFAULT_MODEL_ID,
            },
            "retrieval_gate": None,
        },
        "custom_endpoints": [],
        "deleted_endpoints": [],
        "create_receipts": [],
    }
    payload[collection] = [record]
    original = json.dumps(payload).encode()
    path.write_bytes(original)
    assert ModelSettingsStore(path).load().status == "settings_invalid"
    assert path.read_bytes() == original


def test_settings_size_limit_is_checked_before_replacement(tmp_path):
    host, store, _ = _host_with_store(tmp_path)
    try:
        result = create(
            DashboardApi(facade=host), display_name="超" * (1024 * 1024 // 3)
        )
        assert result[0] == 503 and result[1]["cause"] == "settings_too_large"
        assert result[1]["save_state"] == "not_saved"
        assert not store._path.exists() and store.snapshot().revision == 0
    finally:
        host.close()
