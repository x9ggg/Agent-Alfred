"""Manual custom models use the shared settings/admission boundary, offline."""

import pytest

from agent_alfred.evals.deterministic.test_custom_endpoint_creation import create
from agent_alfred.evals.deterministic.test_model_settings_host import _host_with_store
from agent_alfred.gateway.web.api import DashboardApi
from agent_alfred.runtime.host import SubmitRequest


def test_pin_and_protocol_commit_together_and_unconfigured_models_are_assignable(
    tmp_path,
):
    host, store, provider = _host_with_store(tmp_path)
    api = DashboardApi(facade=host)
    try:
        status, saved = create(api)
        assert status == 200
        endpoint = saved["endpoint_id"]
        status, page = api.mutate_settings(
            dict(
                op="pin",
                expected_revision=1,
                endpoint_id=endpoint,
                model_id="Opaque/Case:42",
                wire_style_override="anthropic",
            )
        )
        assert status == 200
        pin = store.snapshot().pin(endpoint, "Opaque/Case:42")
        assert pin.wire_style_override == "anthropic"
        group = next(row for row in page["endpoints"] if row["endpoint_id"] == endpoint)
        model = group["models"][0]
        assert group["origin"] == "custom" and group["catalog_enabled"] is False
        assert group["configured"] is False
        assert model["support"] == "unknown" and model["support_basis"] is None
        assert model["wire_style_source"] == "user_declared" and model["assignable"]
        for revision, slot in [(2, "primary"), (3, "retrieval_gate")]:
            assert (
                api.mutate_settings(
                    dict(
                        op="assign",
                        expected_revision=revision,
                        endpoint_id=endpoint,
                        model_id="Opaque/Case:42",
                        slot=slot,
                    )
                )[0]
                == 200
            )
        assert provider.capture().retrieval_gate_binding.endpoint_id == endpoint
        host.start()
        refused = host.submit(
            SubmitRequest(
                message="probe",
                purpose="inference_probe",
                endpoint_id=endpoint,
                model_id="Opaque/Case:42",
            )
        )
        assert refused.kind == "endpoint_unconfigured"
        assert refused.run_id is None
    finally:
        host.close()


@pytest.mark.parametrize("style", ["responses", "OpenAI", "", None, [], {}])
def test_invalid_manual_protocol_does_not_leave_a_partial_pin(tmp_path, style):
    host, store, _ = _host_with_store(tmp_path)
    try:
        api = DashboardApi(facade=host)
        _, saved = create(api)
        status, body = api.mutate_settings(
            dict(
                op="pin",
                expected_revision=1,
                endpoint_id=saved["endpoint_id"],
                model_id="opaque",
                wire_style_override=style,
            )
        )
        assert status == 400 and body["code"] == "settings_invalid"
        assert store.snapshot().revision == 1
        assert store.snapshot().pin(saved["endpoint_id"], "opaque") is None
    finally:
        host.close()


@pytest.mark.parametrize("model_id", ["", "   "])
def test_empty_manual_model_id_is_rejected_without_publishing_an_unreadable_pin(
    tmp_path, model_id
):
    host, store, _ = _host_with_store(tmp_path)
    try:
        api = DashboardApi(facade=host)
        _, saved = create(api)
        assert (
            api.mutate_settings(
                dict(
                    op="pin",
                    expected_revision=1,
                    endpoint_id=saved["endpoint_id"],
                    model_id=model_id,
                    wire_style_override="openai",
                )
            )[0]
            == 400
        )
        assert store.snapshot().revision == 1
    finally:
        host.close()


def test_custom_support_evidence_expires_by_generation_but_audit_stays(tmp_path):
    from agent_alfred.endpoints import resolve_model
    from agent_alfred.evals.deterministic.test_custom_endpoint_transport import captured
    from agent_alfred.evals.deterministic.test_support_overrides import override
    from agent_alfred.support_overrides import SupportOverrides

    before = captured(tmp_path, "openai")
    binding = before.primary_binding
    evidence = override(
        endpoint_id=binding.endpoint_id,
        model_id=before.model_id,
        effective_generation=binding.effective_generation,
    )
    store = SupportOverrides()
    assert store.record(evidence)

    def support(generation):
        return resolve_model(
            binding.endpoint_id,
            before.model_id,
            wire_style_override="openai",
            endpoints=(binding.endpoint,),
            overrides=store,
            effective_generation=generation,
        )

    assert support(binding.effective_generation).support == "unsupported"
    assert support("next").support == "unknown"
    assert store.for_run("run") == (evidence,)
    assert store.record(
        override(
            endpoint_id=binding.endpoint_id,
            model_id=before.model_id,
            effective_generation="next",
            run_id="second",
        )
    )
    assert support("next").support == "unsupported"
    assert len(store.for_run("run")) == len(store.for_run("second")) == 1


@pytest.mark.parametrize("style", ["openai", "anthropic"])
def test_host_run_uses_none_auth_and_persists_captured_custom_source(tmp_path, style):
    import json

    import httpx2 as httpx

    from agent_alfred.clock import FakeClock
    from agent_alfred.endpoint_factory import EndpointClientFactory
    from agent_alfred.evals.deterministic.test_custom_endpoint_transport import answer
    from agent_alfred.runtime.memory import GATE_SYSTEM

    seen = []

    def send(request):
        seen.append(request)
        body = json.loads(request.content)
        gate = GATE_SYSTEM in request.content.decode()
        if style == "openai":
            gate = any(
                row.get("role") == "system" and row.get("content") == GATE_SYSTEM
                for row in body.get("messages", [])
            )
        else:
            gate = any(row.get("text") == GATE_SYSTEM for row in body.get("system", []))
        payload = answer(style)
        if gate:
            text = '{"retrieve":false,"query":null,"reason_code":"greeting"}'
            if style == "openai":
                payload["choices"][0]["message"]["content"] = text
            else:
                payload["content"][0]["text"] = text
        return httpx.Response(200, json=payload)

    with httpx.Client(transport=httpx.MockTransport(send)) as http:
        factory = EndpointClientFactory(
            clock=FakeClock(), http_client=http, max_retries=0
        )
        host, store, _ = _host_with_store(tmp_path, factory=factory)
        api = DashboardApi(facade=host)
        host.start()
        try:
            _, created = create(api, authentication={"mode": "none"})
            endpoint = created["endpoint_id"]
            assert (
                api.mutate_settings(
                    dict(
                        op="pin",
                        expected_revision=1,
                        endpoint_id=endpoint,
                        model_id="Opaque/Case",
                        wire_style_override=style,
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
                        model_id="Opaque/Case",
                        slot="primary",
                    )
                )[0]
                == 200
            )
            group = next(
                row
                for row in host.models()["endpoints"]
                if row["endpoint_id"] == endpoint
            )
            assert group["models"][0]["probe_enabled"]
            submitted = host.submit(
                SubmitRequest(message="/skills off\nhello", stream=False)
            )
            assert submitted.kind == "accepted"
            result = host.wait(submitted.run_id)
            assert result.outcome == "completed"
            facts = host.read_run_evidence(
                submitted.run_id, trace_root=tmp_path / "traces"
            )
            assert facts["endpoint_bindings_status"] == "available"
            assert facts["endpoint_bindings"]["primary"]["endpoint_id"] == endpoint
            assert (
                facts["endpoint_bindings"]["primary"]["authentication_mode"] == "none"
            )
            assert (
                facts["endpoint_bindings"]["retrieval_gate"]["endpoint_id"] == endpoint
            )
            assert facts["endpoint_bindings"]["primary"]["wire_style"] == style
            assert (
                host.connections()["endpoints"][-1]["observation"]["state"]
                == "connected"
            )
            assert len(seen) >= 1
            assert all(
                "authorization" not in req.headers and "x-api-key" not in req.headers
                for req in seen
            )
            # Capturing a binding is not usage. Real SDK dispatch has produced
            # a committed Attempt, whose absent usage remains unknown.
            assert facts["attempts"]
            assert all(
                a["usage"]["total_input_tokens"] is None for a in facts["attempts"]
            )
            assert all(a["cost"]["state"] == "unknown" for a in facts["attempts"])
        finally:
            host.close()


def test_reread_retires_custom_support_and_observation_and_keeps_old_secrets_protected(
    tmp_path,
):
    from agent_alfred.connections import CredentialOverlay
    from agent_alfred.evals.deterministic.test_support_overrides import override
    from agent_alfred.runtime.transport import VersionedTransportPool

    class Factory:
        transport_pool = VersionedTransportPool(lambda snapshot: snapshot)

        def invalidate_endpoint(self, endpoint_id):
            self.transport_pool.discard(endpoint_id)

        def invalidate_all(self):
            self.transport_pool.discard_all()

        def close(self):
            self.transport_pool.close()

    path = tmp_path / ".env"
    path.write_text(
        "MODEL_URL=https://first.example/v1\nARBITRARY_NAME=custom-key-before\n"
    )
    overlay = CredentialOverlay(process_env={}, dotenv_path=str(path))
    host, store, provider = _host_with_store(
        tmp_path, factory=Factory(), environ=overlay.values()
    )
    host._credentials = overlay
    api = DashboardApi(facade=host)
    try:
        _, saved = create(
            api,
            base_url_source={"mode": "environment", "variable": "MODEL_URL"},
            authentication={"mode": "environment", "variable": "ARBITRARY_NAME"},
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
        first = provider.capture()
        assert first.primary_binding.base_url == "https://first.example/v1"
        host._support_overrides.record(
            override(
                endpoint_id=endpoint,
                model_id="m",
                effective_generation=first.primary_binding.effective_generation,
            )
        )
        host._factory.transport_pool.store_observation(endpoint, {"state": "connected"})
        assert (
            next(
                row
                for row in host.models()["endpoints"]
                if row["endpoint_id"] == endpoint
            )["models"][0]["support"]
            == "unsupported"
        )
        path.write_text(
            "MODEL_URL=https://second.example/prefix\nARBITRARY_NAME=custom-key-after\n"
        )
        # File edits have no effect before the explicit reread.
        assert provider.capture().primary_binding == first.primary_binding
        host.reread_dotenv()
        second = provider.capture()
        assert (
            second.primary_binding.effective_generation
            != first.primary_binding.effective_generation
        )
        assert second.primary_binding.base_url == "https://second.example/prefix"
        assert (
            first.primary_binding.base_url == "https://first.example/v1"
            and first.api_key == "custom-key-before"
        )
        current = next(
            row for row in host.models()["endpoints"] if row["endpoint_id"] == endpoint
        )
        assert current["models"][0]["support"] == "unknown"
        assert host._support_overrides.for_run("run")
        assert (
            host.connections()["endpoints"][-1]["observation"]["state"]
            == "configured_untested"
        )
        assert (
            host._redactor.redact_text("custom-key-before custom-key-after")
            == "*** ***"
        )
        path.write_text(
            "MODEL_URL=https://user:custom-key-after@unsafe.example/?s=custom-key-before\n"
        )
        host.reread_dotenv()
        row = host.connections()["endpoints"][-1]
        assert (
            row["base_url"] is None and row["configuration_issue"] == "base_url_invalid"
        )
        assert "custom-key-before" not in str(row) and "custom-key-after" not in str(
            row
        )
        assert provider.capture().primary_binding.base_url == ""
        assert store.snapshot().assignments.primary.endpoint_id == endpoint
    finally:
        host.close()


def test_same_model_under_two_endpoints_uses_each_frozen_role_credential_and_price(
    tmp_path,
):
    import json
    from decimal import Decimal

    import httpx2 as httpx

    from agent_alfred.catalog import CatalogState
    from agent_alfred.clock import FakeClock
    from agent_alfred.endpoint_factory import EndpointClientFactory
    from agent_alfred.evals.deterministic.test_custom_endpoint_transport import answer
    from agent_alfred.model import ModelRef, ModelRequest
    from agent_alfred.pricing import PriceQuote, StaticPriceBook

    sent = []

    def send(request):
        sent.append(request)
        return httpx.Response(200, json=answer("openai"))

    with httpx.Client(transport=httpx.MockTransport(send)) as http:
        factory = EndpointClientFactory(clock=FakeClock(), http_client=http)
        host, store, provider = _host_with_store(
            tmp_path,
            factory=factory,
            environ={
                "KEY_ONE": "first-endpoint-key",
                "KEY_TWO": "second-endpoint-key",
            },
        )
        api = DashboardApi(facade=host)
        try:
            _, a = create(
                api, authentication={"mode": "environment", "variable": "KEY_ONE"}
            )
            _, b = create(
                api,
                request_id="second-endpoint",
                expected_revision=1,
                authentication={"mode": "environment", "variable": "KEY_TWO"},
            )
            first, second = a["endpoint_id"], b["endpoint_id"]
            # Same display name, URL and model name: identity still owns keys.
            for revision, endpoint in [(2, first), (3, second)]:
                assert (
                    api.mutate_settings(
                        dict(
                            op="pin",
                            expected_revision=revision,
                            endpoint_id=endpoint,
                            model_id="deepseek-v4-flash",
                            wire_style_override="openai",
                        )
                    )[0]
                    == 200
                )
            for revision, endpoint, slot in [
                (4, first, "primary"),
                (5, second, "retrieval_gate"),
            ]:
                assert (
                    api.mutate_settings(
                        dict(
                            op="assign",
                            expected_revision=revision,
                            endpoint_id=endpoint,
                            model_id="deepseek-v4-flash",
                            slot=slot,
                        )
                    )[0]
                    == 200
                )
            config = provider.capture()
            for frozen in (config, config.for_retrieval_gate()):
                factory.create(frozen).respond(
                    ModelRequest(
                        ModelRef(
                            frozen.endpoint_id,
                            frozen.model_id,
                        ),
                        None,
                        (),
                    )
                )
            assert [request.headers["authorization"] for request in sent] == [
                "Bearer first-endpoint-key",
                "Bearer second-endpoint-key",
            ]
            assert factory.transport_pool.client_for(config) is not (
                factory.transport_pool.client_for(config.for_retrieval_gate())
            )
            # A custom destination does not inherit the packaged namesake's
            # price; its own catalog quote cannot migrate to another endpoint.
            static = StaticPriceBook.packaged()
            assert (
                static.quote("opencode-go", "deepseek-v4-flash", "output") is not None
            )
            assert static.quote(first, "deepseek-v4-flash", "output") is None
            factory.transport_pool.store_catalog(
                first,
                CatalogState(
                    "fresh",
                    prices={
                        "deepseek-v4-flash": {
                            "output": PriceQuote(Decimal("7"), "catalog")
                        },
                    },
                ),
            )
            book = factory.catalog_prices()
            assert book.quote(
                first, "deepseek-v4-flash", "output"
            ).unit_price == Decimal("7")
            assert book.quote(second, "deepseek-v4-flash", "output") is None
            assert "first-endpoint-key" not in json.dumps(host.connections())
            assert "second-endpoint-key" not in store._path.read_text()
        finally:
            host.close()
