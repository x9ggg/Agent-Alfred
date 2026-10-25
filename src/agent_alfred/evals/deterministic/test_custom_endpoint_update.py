"""Endpoint edits keep durable identity and retire only changed configuration."""

import pytest

from agent_alfred.catalog import CatalogState
from agent_alfred.evals.deterministic.test_custom_endpoint_creation import (
    create,
    definition,
)
from agent_alfred.evals.deterministic.test_model_settings_host import _host_with_store
from agent_alfred.gateway.web.api import DashboardApi
from agent_alfred.runtime.model_settings import ModelSettingsStore
from agent_alfred.runtime.transport import VersionedTransportPool


class Factory:
    def __init__(self):
        self.transport_pool = VersionedTransportPool(lambda snapshot: snapshot)

    def invalidate_endpoint(self, endpoint_id):
        self.transport_pool.discard(endpoint_id)

    def invalidate_all(self):
        self.transport_pool.discard_all()

    def close(self):
        self.transport_pool.close()


def update(api, endpoint_id, revision, **changes):
    return api.mutate_endpoints(
        {
            "op": "update",
            "endpoint_id": endpoint_id,
            "expected_revision": revision,
            "definition": definition(**changes),
        }
    )


def test_rename_keeps_connection_evidence_but_address_edit_retires_it(tmp_path):
    factory = Factory()
    host, store, _ = _host_with_store(tmp_path, factory=factory)
    api = DashboardApi(facade=host)
    try:
        _, saved = create(api, authentication={"mode": "none"})
        endpoint = saved["endpoint_id"]
        pool = factory.transport_pool
        binding = host._endpoint_registry.resolve(
            endpoint, {}, settings_snapshot=store.snapshot()
        )
        observation = {
            "state": "connected",
            "checked_at": "earlier",
            "checked_via": "real_run",
        }
        pool.store_observation(endpoint, observation)
        pool.store_catalog(endpoint, CatalogState("fresh"))
        epoch = pool.catalog_epoch(endpoint)
        status, renamed = update(
            api, endpoint, 1, display_name="新名称", authentication={"mode": "none"}
        )
        assert status == 200
        assert renamed["endpoint_id"] == endpoint and renamed["request_id"] is None
        assert renamed["settings_revision"] == 2
        assert store.snapshot().endpoint(endpoint).endpoint_revision == 2
        row = renamed["connections"]["endpoints"][-1]
        assert row["definition"]["display_name"] == "新名称"
        assert row["observation"]["checked_at"] == "earlier"
        assert pool.catalog_epoch(endpoint) == epoch
        assert (
            host._endpoint_registry.resolve(
                endpoint, {}, settings_snapshot=store.snapshot()
            ).effective_generation
            == binding.effective_generation
        )
        status, edited = update(
            api,
            endpoint,
            2,
            authentication={"mode": "none"},
            base_url_source={"mode": "literal", "url": "https://next.example/prefix"},
        )
        assert status == 200 and edited["settings_revision"] == 3
        assert store.snapshot().endpoint(endpoint).endpoint_revision == 3
        assert (
            edited["connections"]["endpoints"][-1]["observation"]["state"]
            == "configured_untested"
        )
        assert pool.cached_catalog(endpoint) is None
        pool.store_catalog(endpoint, CatalogState("fresh"), epoch=epoch)
        assert pool.cached_catalog(endpoint) is None
        assert (
            host._endpoint_registry.resolve(
                endpoint, {}, settings_snapshot=store.snapshot()
            ).effective_generation
            != binding.effective_generation
        )
    finally:
        host.close()


def test_failed_environment_preparation_does_not_publish_candidate_generations(
    tmp_path,
    monkeypatch,
):
    from agent_alfred.connections import CredentialOverlay
    from agent_alfred.evals.deterministic.test_support_overrides import override

    path = tmp_path / "chosen.env"
    path.write_text("MODEL_ADDRESS=https://first.example/v1\n")
    overlay = CredentialOverlay({}, str(path))
    factory = Factory()
    host, store, provider = _host_with_store(
        tmp_path,
        factory=factory,
        environ=overlay.values(),
    )
    host._credentials = overlay
    api = DashboardApi(facade=host)
    try:
        _, saved = create(
            api,
            authentication={"mode": "none"},
            base_url_source={"mode": "environment", "variable": "MODEL_ADDRESS"},
        )
        endpoint = saved["endpoint_id"]
        assert (
            api.mutate_settings(
                dict(
                    op="pin",
                    expected_revision=1,
                    endpoint_id=endpoint,
                    model_id="m",
                    wire_style_override="openai",
                )
            )[0]
            == 200
        )
        assert (
            api.mutate_settings(
                dict(
                    op="assign",
                    expected_revision=2,
                    endpoint_id=endpoint,
                    model_id="m",
                    slot="primary",
                )
            )[0]
            == 200
        )
        original = provider.capture().primary_binding
        host._support_overrides.record(
            override(
                endpoint_id=endpoint,
                model_id="m",
                effective_generation=original.effective_generation,
            )
        )
        factory.transport_pool.store_observation(endpoint, {"state": "connected"})
        path.write_text("MODEL_ADDRESS=https://next.example/v2\n")
        prepare = host._integrations.prepare
        monkeypatch.setattr(
            host._integrations,
            "prepare",
            lambda values: (_ for _ in ()).throw(RuntimeError("controlled")),
        )
        assert api.reread_env() == (400, {"code": "dotenv_reload_failed"})
        assert provider.capture().primary_binding == original
        assert host.models()["endpoints"][-1]["models"][0]["support"] == "unsupported"
        assert (
            host.connections()["endpoints"][-1]["observation"]["state"] == "connected"
        )
        monkeypatch.setattr(host._integrations, "prepare", prepare)
        assert api.reread_env()[0] == 200
        next_binding = provider.capture().primary_binding
        assert next_binding.base_url == "https://next.example/v2"
        assert (
            int(next_binding.effective_generation)
            == int(original.effective_generation) + 1
        )
        path.write_text('MODEL_ADDRESS="unterminated\n')
        assert api.reread_env() == (400, {"code": "dotenv_reload_failed"})
        assert provider.capture().primary_binding == next_binding
    finally:
        host.close()


def test_saved_auxiliary_apply_failure_blocks_affected_calls_but_not_primary_probe(
    tmp_path,
):
    from agent_alfred.connections import CredentialOverlay
    from agent_alfred.model import ScriptedModel, ScriptedModelFactory
    from agent_alfred.runtime.host import SubmitRequest

    class FailingFactory(ScriptedModelFactory):
        fail = None

        def invalidate_endpoint(self, endpoint_id):
            if self.fail == endpoint_id:
                raise RuntimeError("controlled cleanup failure")

    path = tmp_path / "selected.env"
    path.write_text("")
    factory = FailingFactory(ScriptedModel(["healthy probe", "recovered probe"]))
    host, store, provider = _host_with_store(tmp_path, factory=factory)
    host._credentials = CredentialOverlay({}, str(path))
    api = DashboardApi(facade=host)
    host.start()
    try:
        _, first = create(api, authentication={"mode": "none"})
        _, second = create(
            api,
            request_id="auxiliary",
            expected_revision=1,
            authentication={"mode": "none"},
        )
        primary, auxiliary = first["endpoint_id"], second["endpoint_id"]
        for revision, endpoint in [(2, primary), (3, auxiliary)]:
            assert (
                api.mutate_settings(
                    dict(
                        op="pin",
                        expected_revision=revision,
                        endpoint_id=endpoint,
                        model_id="m",
                        wire_style_override="openai",
                    )
                )[0]
                == 200
            )
        for revision, endpoint, slot in [
            (4, primary, "primary"),
            (5, auxiliary, "retrieval_gate"),
        ]:
            assert (
                api.mutate_settings(
                    dict(
                        op="assign",
                        expected_revision=revision,
                        endpoint_id=endpoint,
                        model_id="m",
                        slot=slot,
                    )
                )[0]
                == 200
            )
        factory.fail = auxiliary
        status, failure = update(
            api,
            auxiliary,
            6,
            authentication={"mode": "none"},
            base_url_source={"mode": "literal", "url": "https://new.example/v2"},
        )
        assert status == 503 and failure["save_state"] == "saved"
        view = api.connections()[1]
        assert view["settings_revision"] == 7
        assert view["endpoints"][-1]["application_state"] == "not_applied"
        assert (
            provider.capture().retrieval_gate_binding.base_url
            == "https://new.example/v2"
        )
        healthy = host.submit(
            SubmitRequest(
                message="probe",
                purpose="inference_probe",
                endpoint_id=primary,
                model_id="m",
            )
        )
        assert healthy.kind == "accepted"
        assert host.wait(healthy.run_id).outcome == "completed"
        assert host.submit(SubmitRequest(message="chat")).kind == "admission_failed"
        assert (
            host.submit(
                SubmitRequest(
                    message="probe",
                    purpose="inference_probe",
                    endpoint_id=auxiliary,
                    model_id="m",
                )
            ).kind
            == "admission_failed"
        )
        factory.fail = None
        assert api.reread_env()[0] == 200
        assert store.snapshot().revision == 7
        assert api.connections()[1]["endpoints"][-1]["application_state"] == "applied"
        restored = host.submit(
            SubmitRequest(
                message="probe",
                purpose="inference_probe",
                endpoint_id=auxiliary,
                model_id="m",
            )
        )
        assert restored.kind == "accepted"
        assert host.wait(restored.run_id).outcome == "completed"
    finally:
        host.close()


@pytest.mark.parametrize("method", ["edit", "environment"])
def test_public_runs_use_new_binding_while_recorded_run_keeps_old_source(
    tmp_path, method
):
    import httpx2 as httpx

    from agent_alfred.clock import FakeClock
    from agent_alfred.connections import CredentialOverlay
    from agent_alfred.endpoint_factory import EndpointClientFactory
    from agent_alfred.evals.deterministic.test_custom_endpoint_transport import answer
    from agent_alfred.runtime.host import SubmitRequest

    seen = []

    def send(request):
        seen.append((str(request.url), request.headers.get("authorization")))
        return httpx.Response(200, json=answer("openai"))

    path = tmp_path / "startup.env"
    path.write_text(
        "MODEL_URL=https://first.example/v1\nROTATING_KEY=synthetic-first-secret\n"
    )
    overlay = CredentialOverlay({}, str(path))
    with httpx.Client(transport=httpx.MockTransport(send)) as http:
        factory = EndpointClientFactory(clock=FakeClock(), http_client=http)
        host, store, provider = _host_with_store(
            tmp_path, factory=factory, environ=overlay.values()
        )
        host._credentials = overlay
        api = DashboardApi(facade=host)
        host.start()
        try:
            source = {"mode": "environment", "variable": "MODEL_URL"}
            auth = {"mode": "environment", "variable": "ROTATING_KEY"}
            _, saved = create(api, base_url_source=source, authentication=auth)
            endpoint = saved["endpoint_id"]
            assert (
                api.mutate_settings(
                    dict(
                        op="pin",
                        expected_revision=1,
                        endpoint_id=endpoint,
                        model_id="m",
                        wire_style_override="openai",
                    )
                )[0]
                == 200
            )
            assert (
                api.mutate_settings(
                    dict(
                        op="assign",
                        expected_revision=2,
                        endpoint_id=endpoint,
                        model_id="m",
                        slot="primary",
                    )
                )[0]
                == 200
            )

            def probe():
                result = host.submit(
                    SubmitRequest(
                        message="probe",
                        purpose="inference_probe",
                        endpoint_id=endpoint,
                        model_id="m",
                    )
                )
                assert result.kind == "accepted"
                assert host.wait(result.run_id).outcome == "completed"
                return result.run_id

            old_run = probe()
            frozen = provider.capture()
            if method == "edit":
                status, changed = update(
                    api,
                    endpoint,
                    3,
                    display_name="edited destination",
                    base_url_source={
                        "mode": "literal",
                        "url": "https://second.example/prefix",
                    },
                    authentication={"mode": "none"},
                )
                assert status == 200 and changed["application_state"] == "applied"
            else:
                path.write_text(
                    "MODEL_URL=https://second.example/prefix\nROTATING_KEY=synthetic-second-secret\n"
                )
                assert api.reread_env()[0] == 200
            new_run = probe()
            assert seen == [
                (
                    "https://first.example/v1/chat/completions",
                    "Bearer synthetic-first-secret",
                ),
                (
                    "https://second.example/prefix/chat/completions",
                    None if method == "edit" else "Bearer synthetic-second-secret",
                ),
            ]
            before = host.read_run_evidence(old_run, trace_root=tmp_path / "traces")[
                "endpoint_bindings"
            ]["primary"]
            after = host.read_run_evidence(new_run, trace_root=tmp_path / "traces")[
                "endpoint_bindings"
            ]["primary"]
            assert before["base_url"] == "https://first.example/v1"
            assert before["display_name"] == "我的服务"
            assert after["base_url"] == "https://second.example/prefix"
            assert before["effective_generation"] != after["effective_generation"]
            from types import SimpleNamespace

            stale = SimpleNamespace(
                snapshot=frozen, request=SimpleNamespace(purpose="inference_probe")
            )
            host.record_connection_observation(stale, "failed", "old failure")
            assert (
                host.connections()["endpoints"][-1]["observation"]["state"]
                == "connected"
            )
            if method == "environment":
                path.write_text(
                    "MODEL_URL=https://user:synthetic-second-secret@unsafe.example/?secret=synthetic-first-secret\n"
                )
                assert api.reread_env()[0] == 200
                row = api.connections()[1]["endpoints"][-1]
                assert row["configuration_issue"] == "base_url_invalid"
                assert row["base_url"] is None and row["application_state"] == "applied"
                assert (
                    host.submit(
                        SubmitRequest(
                            message="probe",
                            purpose="inference_probe",
                            endpoint_id=endpoint,
                            model_id="m",
                        )
                    ).kind
                    == "endpoint_unconfigured"
                )
                assert "synthetic-" not in str(row)
                path.write_text("")
                assert api.reread_env()[0] == 200
                assert (
                    api.connections()[1]["endpoints"][-1]["configuration_issue"]
                    == "base_url_missing"
                )
                assert (
                    host.submit(
                        SubmitRequest(
                            message="probe",
                            purpose="inference_probe",
                            endpoint_id=endpoint,
                            model_id="m",
                        )
                    ).kind
                    == "endpoint_unconfigured"
                )
                assert len(seen) == 2
        finally:
            host.close()


def test_overtaken_capture_cannot_publish_old_generations_or_retire_current_evidence(
    tmp_path,
    monkeypatch,
):
    from agent_alfred.evals.deterministic.test_support_overrides import override
    from agent_alfred.runtime.host import SubmitRequest

    host, store, provider = _host_with_store(tmp_path, factory=Factory())
    api = DashboardApi(facade=host)
    host.start()
    try:
        _, saved = create(api, authentication={"mode": "none"})
        endpoint = saved["endpoint_id"]
        assert (
            api.mutate_settings(
                dict(
                    op="pin",
                    expected_revision=1,
                    endpoint_id=endpoint,
                    model_id="m",
                    wire_style_override="openai",
                )
            )[0]
            == 200
        )
        assert (
            api.mutate_settings(
                dict(
                    op="assign",
                    expected_revision=2,
                    endpoint_id=endpoint,
                    model_id="m",
                    slot="primary",
                )
            )[0]
            == 200
        )
        original = provider.capture().primary_binding
        resolve = host._endpoint_registry.resolve
        next_binding = None
        overtaken = False

        def pause_old(endpoint_id, environment, **options):
            nonlocal overtaken, next_binding
            if endpoint_id == endpoint and not overtaken:
                overtaken = True
                assert (
                    update(
                        api,
                        endpoint,
                        3,
                        authentication={"mode": "none"},
                        base_url_source={
                            "mode": "literal",
                            "url": "https://new.example/v1",
                        },
                    )[0]
                    == 200
                )
                next_binding = resolve(endpoint, {}, settings_snapshot=store.snapshot())
                host._support_overrides.record(
                    override(
                        endpoint_id=endpoint,
                        model_id="m",
                        effective_generation=next_binding.effective_generation,
                    )
                )
                host._factory.transport_pool.store_observation(
                    endpoint, {"state": "connected"}
                )
            return resolve(endpoint_id, environment, **options)

        monkeypatch.setattr(host._endpoint_registry, "resolve", pause_old)
        assert (
            host.submit(SubmitRequest(message="overtaken")).kind == "admission_failed"
        )
        assert (
            provider.capture().primary_binding.effective_generation
            == next_binding.effective_generation
        )
        assert host.models()["endpoints"][-1]["models"][0]["support"] == "unsupported"
        assert (
            host.connections()["endpoints"][-1]["observation"]["state"] == "connected"
        )
        assert update(api, endpoint, 4, authentication={"mode": "none"})[0] == 200
        returned = provider.capture().primary_binding
        assert returned.base_url == original.base_url
        assert (
            int(returned.effective_generation)
            == int(next_binding.effective_generation) + 1
        )
    finally:
        host.close()


def test_update_rejects_bad_forms_stale_tabs_external_changes_and_builtin_identity(
    tmp_path,
):
    host, store, _ = _host_with_store(tmp_path)
    api = DashboardApi(facade=host)
    try:
        _, saved = create(api)
        endpoint = saved["endpoint_id"]
        original = store._path.read_bytes()
        for changes in [
            {"authentication": {"mode": "none", "variable": "HIDDEN_OLD_KEY"}},
            {
                "base_url_source": {
                    "mode": "literal",
                    "url": "https://safe.example",
                    "variable": "OLD_ADDRESS",
                }
            },
            {"api_key": "never-accepted-secret"},
        ]:
            assert update(api, endpoint, 1, **changes)[0] == 400
            assert store._path.read_bytes() == original
        assert update(api, "openai", 1)[1]["code"] == "endpoint_readonly"
        assert update(api, "unknown", 1)[0] == 404
        status, conflict = update(api, endpoint, 0, display_name="stale")
        assert status == 409 and conflict["cause"] == "stale_revision"
        assert store.snapshot().revision == 1
        store._path.write_bytes(original + b"\n")
        status, conflict = update(api, endpoint, 1, display_name="external")
        assert status == 409 and conflict["cause"] == "external_change"
        assert store._path.read_bytes() == original + b"\n"
    finally:
        host.close()


def test_run_occupancy_and_failed_recording_keep_edit_and_reread_gate_reasons(tmp_path):
    import threading

    from agent_alfred.model import ScriptedModel, ScriptedModelFactory
    from agent_alfred.runtime.host import SubmitRequest

    gate = threading.Event()
    model = ScriptedModel(["ok"], gate=gate)
    host, store, _ = _host_with_store(tmp_path, factory=ScriptedModelFactory(model))
    api = DashboardApi(facade=host)
    host.start()
    try:
        _, saved = create(api)
        result = host.submit(SubmitRequest(message="hold"))
        assert result.kind == "accepted" and model.entered.wait(2)
        for action in [lambda: update(api, saved["endpoint_id"], 1), api.reread_env]:
            assert action() == (409, {"code": "mutation_in_flight"})
        assert store.snapshot().revision == 1
        gate.set()
        host.wait(result.run_id)
        host._store._poisoned.set()
        assert update(api, saved["endpoint_id"], 1) == (
            503,
            {"code": "recording_unavailable"},
        )
        assert api.reread_env() == (503, {"code": "recording_unavailable"})
    finally:
        gate.set()
        host.close()


def test_saved_edit_retains_failed_cleanup_owner_until_explicit_reread(tmp_path):
    from agent_alfred.connections import CredentialOverlay

    class Resource:
        calls = 0

        def close(self):
            self.calls += 1
            if self.calls == 1:
                raise OSError("controlled close failure")

    resource = Resource()
    factory = Factory()
    factory.transport_pool = VersionedTransportPool(
        lambda snapshot: resource, close=lambda client: client.close()
    )
    path = tmp_path / "chosen.env"
    path.write_text("")
    host, store, provider = _host_with_store(tmp_path, factory=factory)
    host._credentials = CredentialOverlay({}, str(path))
    api = DashboardApi(facade=host)
    try:
        _, saved = create(api, authentication={"mode": "none"})
        endpoint = saved["endpoint_id"]
        assert (
            api.mutate_settings(
                dict(
                    op="pin",
                    expected_revision=1,
                    endpoint_id=endpoint,
                    model_id="m",
                    wire_style_override="openai",
                )
            )[0]
            == 200
        )
        assert (
            api.mutate_settings(
                dict(
                    op="assign",
                    expected_revision=2,
                    endpoint_id=endpoint,
                    model_id="m",
                    slot="primary",
                )
            )[0]
            == 200
        )
        factory.transport_pool.client_for(provider.capture())
        status, failure = update(
            api,
            endpoint,
            3,
            authentication={"mode": "none"},
            base_url_source={"mode": "literal", "url": "https://new.example/v1"},
        )
        assert status == 503 and failure["save_state"] == "saved"
        assert resource.calls == 1
        assert (
            ModelSettingsStore(store._path).load().endpoint(endpoint).endpoint_revision
            == 2
        )
        assert (
            api.connections()[1]["endpoints"][-1]["application_state"] == "not_applied"
        )
        assert api.reread_env()[0] == 200
        assert resource.calls == 2
        assert store.snapshot().revision == 4
        assert api.connections()[1]["endpoints"][-1]["application_state"] == "applied"
    finally:
        host.close()


def test_uncertain_edit_keeps_old_memory_and_requires_authoritative_restart(
    tmp_path, monkeypatch
):
    import os
    import stat

    from agent_alfred import atomic_config
    from agent_alfred.runtime.host import SubmitRequest

    host, store, _ = _host_with_store(tmp_path)
    api = DashboardApi(facade=host)
    host.start()
    sync = os.fsync
    try:
        _, saved = create(api, authentication={"mode": "none"})
        endpoint = saved["endpoint_id"]

        def fail_directory(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError("controlled uncertain directory sync")
            return sync(fd)

        monkeypatch.setattr(atomic_config.os, "fsync", fail_directory)
        status, failure = update(
            api,
            endpoint,
            1,
            display_name="durable edited name",
            authentication={"mode": "none"},
        )
        assert status == 503 and failure["save_state"] == "unknown"
        assert store.snapshot().status == "settings_write_uncertain"
        assert store.snapshot().endpoint(endpoint).endpoint_revision == 1
        assert (
            host.submit(SubmitRequest(message="refuse uncertain")).kind
            == "admission_failed"
        )
        assert api.reread_env()[1]["save_state"] == "unknown"
        assert update(api, endpoint, 1)[1]["save_state"] == "unknown"
        authoritative = ModelSettingsStore(store._path).load()
        assert authoritative.revision == 2
        assert (
            authoritative.endpoint(endpoint).definition.display_name
            == "durable edited name"
        )
        assert authoritative.endpoint(endpoint).endpoint_revision == 2
    finally:
        monkeypatch.setattr(atomic_config.os, "fsync", sync)
        host.close()


def test_process_environment_priority_and_noop_reread_preserve_current_evidence(
    tmp_path,
):
    from agent_alfred.connections import CredentialOverlay

    path = tmp_path / "startup.env"
    path.write_text("MODEL_URL=https://file.example/v1\nMODEL_KEY=file-only-secret\n")
    overlay = CredentialOverlay(
        {"MODEL_URL": "https://process.example/v1", "MODEL_KEY": "process-secret"},
        str(path),
    )
    factory = Factory()
    host, store, provider = _host_with_store(
        tmp_path, factory=factory, environ=overlay.values()
    )
    host._credentials = overlay
    api = DashboardApi(facade=host)
    try:
        _, saved = create(
            api,
            base_url_source={"mode": "environment", "variable": "MODEL_URL"},
            authentication={"mode": "environment", "variable": "MODEL_KEY"},
        )
        endpoint = saved["endpoint_id"]
        binding = host._endpoint_registry.resolve(
            endpoint, overlay.values(), settings_snapshot=store.snapshot()
        )
        factory.transport_pool.store_observation(
            endpoint, {"state": "connected", "checked_at": "earlier"}
        )
        epoch = factory.transport_pool.catalog_epoch(endpoint)
        path.write_text(
            "MODEL_URL=https://edited-file.example/v2\nMODEL_KEY=edited-file-secret\n"
        )
        assert api.reread_env()[0] == 200
        current = host._endpoint_registry.resolve(
            endpoint, overlay.values(), settings_snapshot=store.snapshot()
        )
        assert current.base_url == "https://process.example/v1"
        assert current.api_key == "process-secret"
        assert current.effective_generation == binding.effective_generation
        assert factory.transport_pool.catalog_epoch(endpoint) == epoch
        assert (
            api.connections()[1]["endpoints"][-1]["observation"]["checked_at"]
            == "earlier"
        )
    finally:
        host.close()
