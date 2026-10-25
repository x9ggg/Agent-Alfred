"""Custom standard catalogs use the same checked HTTP boundary as models."""

import json
import threading

import httpx2 as httpx
import pytest

from agent_alfred.catalog import list_models
from agent_alfred.clock import FakeClock
from agent_alfred.endpoint_resolution import EndpointBinding
from agent_alfred.endpoints import ModelEndpoint
from agent_alfred.runtime.transport import VersionedTransportPool


def response(body, *, status=200, headers=None):
    return httpx.Response(
        status, headers=headers, stream=httpx.ByteStream(json.dumps(body).encode())
    )


def binding(kind="openai", mode="none", url="https://catalog.example/prefix/v1"):
    endpoint = ModelEndpoint(
        "custom-catalog", url, "CATALOG_KEY", origin="custom", catalog_kind=kind
    )
    return EndpointBinding(
        endpoint,
        "custom",
        "任意名称",
        1,
        {"mode": "literal", "url": url},
        mode,
        "1",
        "frozen-only" if mode == "environment" else None,
    )


@pytest.mark.parametrize("kind", ["openai", "anthropic"])
@pytest.mark.parametrize("mode", ["none", "environment"])
def test_custom_catalog_explicit_kind_owns_path_and_auth(kind, mode, monkeypatch):
    from agent_alfred.custom_catalog import CheckedCatalogTransport

    monkeypatch.setenv("OPENAI_API_KEY", "unrelated-openai")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "unrelated-anthropic")
    seen = []

    def send(request):
        seen.append(request)
        return httpx.Response(
            200, stream=httpx.ByteStream(b'{"data":[{"id":"Opaque/Case"}]}')
        )

    captured = binding(kind, mode)
    transport = CheckedCatalogTransport(mock_transport=httpx.MockTransport(send))
    pool = VersionedTransportPool(lambda snapshot: snapshot)
    try:
        state = list_models(
            captured.endpoint,
            api_key=captured.api_key,
            binding=captured,
            transport=None,
            custom_transport=transport,
            clock=FakeClock(),
            pool=pool,
        )
        assert state.health == "fresh"
        assert [model.model_id for model in state.models] == ["Opaque/Case"]
        assert str(seen[0].url) == "https://catalog.example/prefix/v1/models"
        expected = (
            {}
            if mode == "none"
            else (
                {"authorization": "Bearer frozen-only"}
                if kind == "openai"
                else {"x-api-key": "frozen-only"}
            )
        )
        assert {
            name: seen[0].headers[name]
            for name in ("authorization", "x-api-key")
            if name in seen[0].headers
        } == expected
        assert ("anthropic-version" in seen[0].headers) == (kind == "anthropic")
        assert seen[0].headers["accept-encoding"] == "identity"
        assert pool.cached_observation(captured.endpoint_id) is None
    finally:
        transport.close()


def test_catalog_pages_encode_cursor_and_keep_origin_and_path():
    from agent_alfred.custom_catalog import CheckedCatalogTransport

    seen = []
    cursor = "a &/https://elsewhere.example?secret=x#tail"

    def send(request):
        seen.append(request)
        if len(seen) == 1:
            return response(
                {"data": [{"id": "first"}], "has_more": True, "last_id": cursor}
            )
        return response({"data": [{"id": "second"}], "has_more": False})

    captured = binding("anthropic")
    transport = CheckedCatalogTransport(mock_transport=httpx.MockTransport(send))
    try:
        result = list_models(
            captured.endpoint,
            api_key=None,
            binding=captured,
            custom_transport=transport,
            transport=None,
            clock=FakeClock(),
            pool=VersionedTransportPool(lambda snapshot: snapshot),
        )
        assert [row.model_id for row in result.models] == ["first", "second"]
        assert seen[1].url.params["after_id"] == cursor
        assert all(
            r.url.host == "catalog.example" and r.url.path == "/prefix/v1/models"
            for r in seen
        )
    finally:
        transport.close()


@pytest.mark.parametrize(
    "failure,reason",
    [
        ("repeat", "repeated_catalog_cursor"),
        ("later_http", "http_503"),
        ("large", "catalog_too_large"),
        ("deadline", "TimeoutError"),
        ("encoding", "catalog_encoding_unsupported"),
        ("cursor", "invalid_catalog_cursor"),
    ],
)
def test_failed_whole_lookup_keeps_only_previous_models_and_stale_prices(
    failure, reason
):
    from agent_alfred.catalog import CatalogPriceBook
    from agent_alfred.custom_catalog import CheckedCatalogTransport

    captured, clock = binding("anthropic"), FakeClock()
    calls = []

    def send(request):
        calls.append(request)
        if len(calls) == 1:
            return response(
                {"data": [{"id": "kept", "pricing": {"prompt": 1, "completion": 2}}]}
            )
        if len(calls) == 2:
            if failure == "encoding":
                return response({"data": []}, headers={"content-encoding": "gzip"})
            if failure == "cursor":
                return response({"data": [], "has_more": True})
            if failure == "deadline":
                clock.monotonic_value += 7
            # Individually sub-limit pages must also fit the aggregate bound.
            return response(
                {
                    "data": [{"id": "partial", "padding": "x" * (600 * 1024)}],
                    "has_more": True,
                    "last_id": "a",
                }
            )
        if failure == "later_http":
            return response({}, status=503)
        if failure == "large":
            return response(
                {"data": [{"id": "too-big", "padding": "x" * (600 * 1024)}]}
            )
        if failure == "deadline":
            assert request.extensions["timeout"]["read"] == 3
            clock.monotonic_value += 4
            return response({"data": [{"id": "too-late"}]})
        return response(
            {"data": [{"id": "partial-two"}], "has_more": True, "last_id": "a"}
        )

    transport = CheckedCatalogTransport(mock_transport=httpx.MockTransport(send))
    pool = VersionedTransportPool(lambda snapshot: snapshot)

    def read(refresh=False):
        return list_models(
            captured.endpoint,
            api_key=None,
            binding=captured,
            transport=None,
            custom_transport=transport,
            clock=clock,
            pool=pool,
            refresh=refresh,
        )

    try:
        assert read().health == "fresh"
        clock.monotonic_value = 299
        assert read().health == "fresh" and len(calls) == 1
        clock.monotonic_value = 300
        stale = read()
        assert stale.health == "stale" and stale.last_error == reason
        assert [row.model_id for row in stale.models] == ["kept"]
        assert stale.last_success_at and stale.retry_at
        assert (
            CatalogPriceBook(pool).quote(captured.endpoint_id, "kept", "output").stale
        )
        assert (
            CatalogPriceBook(pool).quote(captured.endpoint_id, "partial", "output")
            is None
        )
        count = len(calls)
        clock.monotonic_value += 59
        assert read().health == "stale" and len(calls) == count
        assert pool.cached_observation(captured.endpoint_id) is None
    finally:
        transport.close()


def test_byte_limit_consumes_bounded_stream_without_content_length():
    from agent_alfred.custom_catalog import CheckedCatalogTransport

    consumed, closed = [], []

    class Stream(httpx.SyncByteStream):
        def __iter__(self):
            for _ in range(100):
                consumed.append(True)
                yield b"x" * (16 * 1024)

        def close(self):
            closed.append(True)

    transport = CheckedCatalogTransport(
        mock_transport=httpx.MockTransport(
            lambda request: httpx.Response(200, stream=Stream())
        )
    )
    captured = binding()
    try:
        result = list_models(
            captured.endpoint,
            binding=captured,
            api_key=None,
            transport=None,
            custom_transport=transport,
            clock=FakeClock(),
            pool=VersionedTransportPool(lambda snapshot: snapshot),
        )
        assert (
            result.health == "unavailable" and result.last_error == "catalog_too_large"
        )
        assert result.models == () and len(consumed) == 65
        assert closed == [True]
    finally:
        transport.close()


def host_catalog(tmp_path, send, *, with_pool=True):
    from agent_alfred.custom_catalog import CheckedCatalogTransport
    from agent_alfred.evals.deterministic.test_custom_endpoint_update import Factory
    from agent_alfred.evals.deterministic.test_model_settings_host import (
        _host_with_store,
    )
    from agent_alfred.gateway.web.api import DashboardApi
    from agent_alfred.model import ScriptedModel, ScriptedModelFactory

    factory = (
        Factory() if with_pool is True else ScriptedModelFactory(ScriptedModel([]))
    )
    if with_pool == "pool_without_hooks":
        factory.transport_pool = VersionedTransportPool(lambda snapshot: snapshot)
    host, store, provider = _host_with_store(
        tmp_path, factory=factory, environ={"UNRELATED": "fixture"}
    )
    host._custom_catalog_transport = CheckedCatalogTransport(
        mock_transport=httpx.MockTransport(send)
    )
    return (
        host,
        store,
        provider,
        DashboardApi(facade=host),
        getattr(factory, "transport_pool", None),
    )


@pytest.mark.parametrize("with_pool", [True, False, "pool_without_hooks"])
def test_disabled_and_enable_save_are_pure_reads_then_dynamic_expand_fetches(
    tmp_path, with_pool
):
    from agent_alfred.evals.deterministic.test_custom_endpoint_creation import create
    from agent_alfred.evals.deterministic.test_custom_endpoint_update import update

    seen = []

    def send(request):
        seen.append(request)
        return response({"data": [{"id": "catalog-only"}]})

    host, store, _, api, _ = host_catalog(tmp_path, send, with_pool=with_pool)
    try:
        # Instantiate scheduler before creating the endpoint to exercise its
        # former static-endpoint-map bug through the real Host.
        host.models()
        _, saved = create(api, authentication={"mode": "none"})
        endpoint = saved["endpoint_id"]
        group = host.models(expand=endpoint, refresh=True)["endpoints"][-1]
        assert not group["catalog_enabled"] and seen == []
        assert (
            update(
                api,
                endpoint,
                1,
                authentication={"mode": "none"},
                catalog_kind="anthropic",
            )[0]
            == 200
        )
        assert seen == []
        group = host.models(expand=endpoint)["endpoints"][-1]
        assert group["catalog_enabled"] and group["catalog"]["health"] == "fresh"
        assert [row["model_id"] for row in group["models"]] == ["catalog-only"]
        assert group["models"][0]["support"] == "unknown"
        assert group["observation"]["state"] == "configured_untested"
        assert store.snapshot().assignments.primary.endpoint_id != endpoint
        assert len(seen) == 1
        assert host.connections()["endpoints"][-1]["catalog"]["health"] == "fresh"
        assert (
            update(
                api,
                endpoint,
                2,
                authentication={"mode": "none"},
                catalog_kind="anthropic",
                base_url_source={"mode": "literal", "url": "https://next.example/v2"},
            )[0]
            == 200
        )
        host.models(expand=endpoint)
        assert len(seen) == 2 and str(seen[-1].url) == "https://next.example/v2/models"
        assert update(api, endpoint, 3, authentication={"mode": "none"})[0] == 200
        assert (
            host.models(expand=endpoint)["endpoints"][-1]["catalog"]["health"]
            == "unfetched"
        )
        assert len(seen) == 2
    finally:
        host.close()


@pytest.mark.parametrize("change", ["edit", "disable", "reread"])
@pytest.mark.parametrize("late_failure", [False, True])
def test_late_custom_lookup_cannot_fill_current_models_or_prices(
    tmp_path, change, late_failure
):
    from agent_alfred.connections import CredentialOverlay
    from agent_alfred.evals.deterministic.test_custom_endpoint_creation import create
    from agent_alfred.evals.deterministic.test_custom_endpoint_update import update

    entered, release = threading.Event(), threading.Event()
    seen = []

    def send(request):
        seen.append(str(request.url))
        if len(seen) == 1:
            entered.set()
            assert release.wait(3)
            return response(
                {"data": [{"id": "old", "pricing": {"prompt": 1, "completion": 2}}]},
                status=503 if late_failure else 200,
            )
        return response(
            {"data": [{"id": "new", "pricing": {"prompt": 3, "completion": 4}}]}
        )

    host, store, _, api, pool = host_catalog(tmp_path, send)
    environment = tmp_path / "selected.env"
    environment.write_text("CATALOG_URL=https://first.example/v1\n")
    host._credentials = CredentialOverlay({}, str(environment))
    old = []
    try:
        _, saved = create(
            api,
            authentication={"mode": "none"},
            catalog_kind="openai",
            base_url_source={"mode": "environment", "variable": "CATALOG_URL"},
        )
        endpoint = saved["endpoint_id"]
        thread = threading.Thread(
            target=lambda: old.append(host.models(expand=endpoint))
        )
        thread.start()
        assert entered.wait(2)
        if change == "reread":
            environment.write_text("CATALOG_URL=https://next.example/v2\n")
            assert api.reread_env()[0] == 200
        else:
            assert (
                update(
                    api,
                    endpoint,
                    store.snapshot().revision,
                    authentication={"mode": "none"},
                    catalog_kind="disabled" if change == "disable" else "anthropic",
                    base_url_source={
                        "mode": "literal",
                        "url": "https://next.example/v2",
                    },
                )[0]
                == 200
            )
        # This new request completes before old IO is released: no joining a
        # previous generation, and no configuration lock held across network.
        current = host.models(expand=endpoint)["endpoints"][-1]
        assert current["catalog"]["health"] == (
            "unfetched" if change == "disable" else "fresh"
        )
        release.set()
        thread.join(3)
        assert not thread.is_alive()
        if change == "disable":
            assert pool.cached_catalog(endpoint) is None and len(seen) == 1
        else:
            cached = pool.cached_catalog(endpoint)
            assert [row.model_id for row in cached.models] == ["new"]
            assert set(cached.prices) == {"new"}
            assert seen[1].startswith("https://next.example/v2/models")
        # The late response also projects current settings, not an old DTO.
        assert old[0]["revision"] == store.snapshot().revision
    finally:
        release.set()
        host.close()


@pytest.mark.parametrize("late_failure", [False, True])
def test_inflight_delete_and_namesake_never_revive_old_catalog_price_or_support(
    tmp_path, late_failure
):
    from agent_alfred.catalog import CatalogPriceBook
    from agent_alfred.evals.deterministic.test_custom_endpoint_creation import create
    from agent_alfred.evals.deterministic.test_custom_endpoint_deletion import delete
    from agent_alfred.evals.deterministic.test_support_overrides import override

    entered, release = threading.Event(), threading.Event()
    calls, old = [], []

    def send(request):
        calls.append(str(request.url))
        first = len(calls) == 1
        if first:
            entered.set()
            assert release.wait(3)
        return response(
            {"data": [{"id": "old" if first else "new",
                       "pricing": {"prompt": 1, "completion": 2}}]},
            status=503 if first and late_failure else 200,
        )

    host, store, _, api, pool = host_catalog(tmp_path, send)
    thread = None
    try:
        declaration = dict(authentication={"mode": "none"}, catalog_kind="openai")
        identity = create(api, **declaration)[1]["endpoint_id"]
        captured = host._endpoint_registry.resolve(
            identity, {}, settings_snapshot=store.snapshot()
        )
        host._support_overrides.record(override(
            endpoint_id=identity, model_id="new",
            effective_generation=captured.effective_generation,
        ))
        thread = threading.Thread(
            target=lambda: old.append(host.models(expand=identity))
        )
        thread.start()
        assert entered.wait(2)
        assert delete(api, identity, store.snapshot().revision)[0] == 200
        replacement = create(
            api, "new-identity", store.snapshot().revision, **declaration
        )[1]["endpoint_id"]
        assert replacement != identity
        current = host.models(expand=replacement)["endpoints"][-1]
        assert [row["model_id"] for row in current["models"]] == ["new"]
        assert current["models"][0]["support"] == "unknown"
        release.set()
        thread.join(3)
        assert not thread.is_alive()
        assert identity not in {row["endpoint_id"] for row in old[0]["endpoints"]}
        assert pool.cached_catalog(identity) is None
        assert CatalogPriceBook(pool).quote(identity, "old", "output") is None
        assert CatalogPriceBook(pool).quote(replacement, "old", "output") is None
        assert CatalogPriceBook(pool).quote(replacement, "new", "output") is not None
        assert [r.model_id for r in pool.cached_catalog(replacement).models] == ["new"]
        assert api.endpoint_receipt({"request_id": "create-once"})[1]["status"] == (
            "deleted"
        )
        assert create(api, **declaration)[0] == 410
        assert len(calls) == 2
        assert host._support_overrides.for_run("run")  # Old audit remains.
    finally:
        release.set()
        if thread is not None:
            thread.join(3)
        host.close()


def test_saved_unapplied_delete_explicit_reread_retries_both_cleanup_owners(tmp_path):
    import gc
    import weakref
    from dataclasses import replace

    from agent_alfred.connections import CredentialOverlay
    from agent_alfred.evals.deterministic.test_custom_endpoint_creation import create
    from agent_alfred.evals.deterministic.test_custom_endpoint_deletion import delete
    from agent_alfred.model import ModelAssignment

    failure, references, closes = [True], [], []

    class Resource(httpx.SyncByteStream):
        def __init__(self):
            references.append(weakref.ref(self))

        def __iter__(self):
            yield b'{"data":[]}'

        def close(self):
            closes.append("catalog")
            if failure[0]:
                raise OSError("controlled catalog cleanup failure")

    class Client:
        def close(self):
            closes.append("model")
            if failure[0]:
                raise OSError("controlled model cleanup failure")

    host, store, provider, api, _ = host_catalog(
        tmp_path, lambda request: httpx.Response(200, stream=Resource())
    )
    pool = host._factory.transport_pool = VersionedTransportPool(
        lambda _: Client(), close=lambda client: client.close()
    )
    selected = tmp_path / "selected.env"
    selected.write_text("UNRELATED=fixture\n")
    host._credentials = CredentialOverlay({}, str(selected))
    try:
        identity = create(
            api, authentication={"mode": "none"}, catalog_kind="openai"
        )[1]["endpoint_id"]
        binding = host._endpoint_registry.resolve(
            identity, {}, settings_snapshot=store.snapshot()
        )
        pool.client_for(replace(
            provider.capture(), primary=ModelAssignment(identity, "m", "openai"),
            primary_binding=binding, api_key=None,
        ))
        assert host.models(expand=identity)["endpoints"][-1]["catalog"]["health"] == (
            "unavailable"
        )
        status, result = delete(api, identity, store.snapshot().revision)
        assert status == 503
        assert (result["save_state"], result["application_state"]) == (
            "saved", "not_applied"
        )
        assert api.endpoint_receipt({"endpoint_id": identity})[1]["status"] == "deleted"
        gc.collect()
        assert references[0]() is not None
        assert api.reread_env()[0] == 400  # Failed cleanup does not pretend recovery.
        failure[0] = False
        assert api.reread_env()[0] == 200
        gc.collect()
        assert references[0]() is None
        receipt = api.endpoint_receipt({"endpoint_id": identity})[1]
        assert (receipt["status"], receipt["application_state"]) == (
            "deleted", "applied"
        )
        assert pool.cached_catalog(identity) is None
        assert closes.count("model") == 2 and closes.count("catalog") >= 3
    finally:
        failure[0] = False
        host.close()


def test_encoded_prefix_is_preserved_and_other_raw_paths_are_rejected():
    from agent_alfred.attempt_io import AttemptIOBudget, bounded_http_io
    from agent_alfred.custom_catalog import CheckedCatalogTransport
    from agent_alfred.custom_http import custom_http_client
    from agent_alfred.resource_rollback import ResumableRollback

    seen = []

    def send(request):
        seen.append(request.url.raw_path)
        return response({"data": []})

    mock = httpx.MockTransport(send)
    captured = binding(url="https://catalog.example/tenant%2F")
    transport = CheckedCatalogTransport(mock_transport=mock)
    owner = ResumableRollback()
    try:
        state = list_models(
            captured.endpoint,
            binding=captured,
            api_key=None,
            transport=None,
            custom_transport=transport,
            clock=FakeClock(),
            pool=VersionedTransportPool(lambda snapshot: snapshot),
        )
        assert state.health == "fresh" and seen == [b"/tenant%2F/models"]
        http = custom_http_client(
            captured,
            style="openai",
            path="/models",
            method="GET",
            rollback=owner,
            mock_transport=mock,
            allow_query=True,
        )
        with bounded_http_io(AttemptIOBudget(FakeClock(), 10)):
            for url in [
                "https://catalog.example/tenant/models",
                "https://catalog.example/tenant//models",
                "https://elsewhere.example/tenant%2F/models",
            ]:
                with pytest.raises(ValueError, match="endpoint_request_forbidden"):
                    http.get(url)
        assert len(seen) == 1
    finally:
        owner.close()
        transport.close()


@pytest.mark.parametrize("edge", ["construction", "response"])
def test_catalog_cleanup_failure_remains_owned_for_host_close_retry(
    tmp_path, monkeypatch, edge
):
    import gc
    import weakref

    from agent_alfred import custom_catalog
    from agent_alfred.evals.deterministic.test_custom_endpoint_creation import create

    refs, closes = [], []

    class Resource(httpx.SyncByteStream):
        def __init__(self):
            refs.append(weakref.ref(self))

        def __iter__(self):
            yield b'{"data":[]}'

        def close(self):
            closes.append(True)
            if len(closes) <= 2:
                raise OSError("controlled cleanup failure")

    def construct(*args, rollback, **kwargs):
        rollback.own(Resource())
        raise ValueError("controlled construction failure")

    host, _, _, api, _ = host_catalog(
        tmp_path, lambda request: httpx.Response(200, stream=Resource())
    )
    try:
        _, created = create(api, authentication={"mode": "none"}, catalog_kind="openai")
        if edge == "construction":
            monkeypatch.setattr(custom_catalog, "custom_http_client", construct)
        state = host.models(expand=created["endpoint_id"])["endpoints"][-1]["catalog"]
        assert state["health"] == "unavailable"
        gc.collect()
        assert refs[0]() is not None
        if edge == "construction":
            with pytest.raises(OSError, match="controlled cleanup failure"):
                host.close()
            gc.collect()
            assert refs[0]() is not None
        assert host.close()
        gc.collect()
        assert closes == [True, True, True] and refs[0]() is None
        assert host.close() and len(closes) == 3
    finally:
        host.close()


@pytest.mark.parametrize("edge", ["registration", "success_exit", "failure_exit"])
def test_fetch_process_control_cannot_leave_close_waiting_for_a_retired_call(edge):
    import inspect
    import sys

    from agent_alfred.custom_catalog import CheckedCatalogTransport

    seen, closed = [], []

    class Stream(httpx.SyncByteStream):
        def __iter__(self):
            yield b'{"data":[]}'

        def close(self):
            closed.append(True)

    def send(request):
        seen.append(request)
        return httpx.Response(
            503 if edge == "failure_exit" else 200, stream=Stream()
        )

    transport = CheckedCatalogTransport(mock_transport=httpx.MockTransport(send))
    lines, start = inspect.getsourcelines(transport.fetch)
    marker = "self._active.add(owner)" if edge == "registration" else "finally:"
    target = (
        start + next(i for i, line in enumerate(lines) if line.strip() == marker) + 1
    )
    signal = KeyboardInterrupt("controlled catalog boundary")
    fired = False

    def interrupt(frame, event, arg):
        nonlocal fired
        if (
            event == "line"
            and frame.f_code is transport.fetch.__func__.__code__
            and frame.f_lineno == target
        ):
            fired = True
            raise signal
        return interrupt

    previous = sys.gettrace()
    try:
        sys.settrace(interrupt)
        with pytest.raises(KeyboardInterrupt) as raised:
            transport.fetch(binding(), FakeClock())
    finally:
        sys.settrace(previous)
    assert fired and raised.value is signal
    assert len(seen) == len(closed) == (0 if edge == "registration" else 1)
    assert transport.close() is True
    assert transport.retry_cleanup() is True
    assert transport.close() is True


def test_close_keeps_a_real_inflight_catalog_owned_until_fetch_exits():
    from agent_alfred.custom_catalog import CheckedCatalogTransport

    entered, release = threading.Event(), threading.Event()
    results = []

    def send(request):
        entered.set()
        assert release.wait(10)
        return response({"data": []})

    transport = CheckedCatalogTransport(mock_transport=httpx.MockTransport(send))
    worker = threading.Thread(
        target=lambda: results.append(transport.fetch(binding(), FakeClock()))
    )
    worker.start()
    try:
        assert entered.wait(10)
        assert transport.close() is False
        assert transport.retry_cleanup() is False
    finally:
        release.set()
        worker.join(10)
    assert not worker.is_alive() and len(results) == 1
    assert transport.close() is True


@pytest.mark.parametrize("case", ["fresh", "forbidden", "large", "redirect"])
def test_production_catalog_path_uses_checked_sockaddr_tls_and_remaining_deadline(
    monkeypatch, case
):
    import os
    import socket
    import ssl

    from agent_alfred import attempt_io
    from agent_alfred.bounded_connect import BoundedConnector
    from agent_alfred.custom_catalog import CheckedCatalogTransport
    from agent_alfred.custom_http import DestinationPolicy

    clock, captured = FakeClock(), binding("anthropic")
    connects, writes, tls, timeouts, resolves, closes = [], [], [], [], [], []
    body = b'{"data":[{"id":"checked"}]}'
    raw = (
        b"HTTP/1.1 200 OK\r\nContent-Length: "
        + str(len(body)).encode()
        + b"\r\n\r\n"
        + body
    )
    if case == "large":
        # Exercise the actual HTTP parser and network stream without a trusted
        # Content-Length, not a pre-parsed mapping or an allocated JSON body.
        raw = b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n" + b"x" * (2 * 1024 * 1024)
    elif case == "redirect":
        raw = (
            b"HTTP/1.1 307 Temporary Redirect\r\nContent-Length: 0\r\n"
            b"Location: http://169.254.169.254/stolen\r\n\r\n"
        )
    received = []
    read_fd, write_fd = os.pipe()

    class Resolver:
        def resolve(self, host, port, budget):
            resolves.append((host, port))
            return [
                (
                    socket.AF_INET,
                    socket.SOCK_STREAM,
                    socket.IPPROTO_TCP,
                    ("169.254.169.254" if case == "forbidden" else "10.1.2.3", port),
                )
            ]

    class Socket:
        def __init__(self, *args):
            self.response = raw

        def setsockopt(self, *args):
            pass

        def settimeout(self, timeout):
            timeouts.append(timeout)

        def connect(self, address):
            connects.append(address)
            clock.monotonic_value += 1

        def send(self, value):
            writes.append(bytes(value))
            return len(value)

        def recv(self, count):
            result, self.response = self.response[:count], self.response[count:]
            received.append(len(result))
            return result

        def fileno(self):
            return read_fd

        def close(self):
            closes.append(True)

    class TLS:
        def __init__(self, stream, context, hostname, timeout):
            tls.append((context.verify_mode, context.check_hostname, hostname, timeout))
            self.stream = stream
            clock.monotonic_value += 1

        def read(self, count, timeout=None):
            self.stream.settimeout(timeout)
            return self.stream.recv(count)

        def write(self, value, timeout=None):
            self.stream.settimeout(timeout)
            self.stream.sendall(value)

        def get_extra_info(self, name):
            return None

    monkeypatch.setattr(attempt_io, "TLSinTLSStream", TLS)
    monkeypatch.setenv("HTTPS_PROXY", "http://unwanted-proxy.invalid:1234")
    transport = CheckedCatalogTransport(
        connector=BoundedConnector(
            resolver=Resolver(),
            socket_factory=Socket,
            address_policy=DestinationPolicy("https"),
        )
    )
    try:
        result = list_models(
            captured.endpoint,
            api_key=None,
            binding=captured,
            transport=None,
            custom_transport=transport,
            clock=clock,
            pool=VersionedTransportPool(lambda snapshot: snapshot),
        )
        assert resolves == [("catalog.example", 443)]
        if case != "forbidden":
            if case == "fresh":
                assert (
                    result.health == "fresh" and result.models[0].model_id == "checked"
                )
            else:
                assert result.health == "unavailable" and result.models == ()
                assert result.last_error == (
                    "catalog_too_large" if case == "large" else "http_307"
                )
                if case == "large":
                    assert 1024 * 1024 < sum(received) <= 1024 * 1024 + 64 * 1024
            assert connects == [("10.1.2.3", 443)]
            assert tls == [(ssl.CERT_REQUIRED, True, "catalog.example", 9)]
            assert all(0 < value <= 10 for value in timeouts) and min(timeouts) == 8
            sent = b"".join(writes).lower()
            assert b"get /prefix/v1/models http/1.1" in sent
            assert (
                b"accept-encoding: identity" in sent and b"anthropic-version:" in sent
            )
            assert b"authorization:" not in sent and b"x-api-key:" not in sent
            assert closes == [True]
        else:
            assert result.health == "unavailable" and result.models == ()
            assert connects == writes == tls == []
    finally:
        transport.close()
        os.close(read_fd)
        os.close(write_fd)


def test_global_invalidation_fences_a_catalog_before_its_first_result():
    pool = VersionedTransportPool(lambda snapshot: snapshot)
    epoch = pool.catalog_epoch("first-lookup")
    pool.discard_all()
    from agent_alfred.catalog import CatalogState

    pool.store_catalog("first-lookup", CatalogState("fresh"), epoch=epoch)
    assert pool.cached_catalog("first-lookup") is None


def test_edit_between_capture_and_dispatch_cannot_borrow_the_new_epoch(
    tmp_path, monkeypatch
):
    from agent_alfred.evals.deterministic.test_custom_endpoint_creation import create
    from agent_alfred.evals.deterministic.test_custom_endpoint_update import update

    entered, release = threading.Event(), threading.Event()
    seen = []

    def send(request):
        seen.append(str(request.url))
        return response({"data": [{"id": "current"}]})

    host, store, _, api, pool = host_catalog(tmp_path, send)
    try:
        _, created = create(api, authentication={"mode": "none"}, catalog_kind="openai")
        endpoint = created["endpoint_id"]
        scheduler = host._catalog_scheduler()
        ensure = scheduler.ensure

        def delay(*args, **kwargs):
            if threading.current_thread().name == "captured-catalog":
                entered.set()
                assert release.wait(3)
            return ensure(*args, **kwargs)

        monkeypatch.setattr(scheduler, "ensure", delay)
        old = threading.Thread(
            target=lambda: host.models(expand=endpoint), name="captured-catalog"
        )
        old.start()
        assert entered.wait(2)
        assert (
            update(
                api,
                endpoint,
                1,
                authentication={"mode": "none"},
                catalog_kind="openai",
                base_url_source={
                    "mode": "literal",
                    "url": "https://current.example/v2",
                },
            )[0]
            == 200
        )
        host.models(expand=endpoint)
        release.set()
        old.join(3)
        assert not old.is_alive()
        assert seen == ["https://current.example/v2/models"]
        assert pool.cached_catalog(endpoint).models[0].model_id == "current"
        assert store.snapshot().revision == 2
    finally:
        release.set()
        host.close()


def test_same_model_id_has_catalog_prices_only_under_its_own_endpoint():
    from dataclasses import replace
    from decimal import Decimal

    from agent_alfred.catalog import CatalogPriceBook
    from agent_alfred.custom_catalog import CheckedCatalogTransport

    captured = binding()
    other = replace(
        captured,
        endpoint=replace(
            captured.endpoint,
            endpoint_id="custom-other",
            base_url="https://other.example/v1",
        ),
    )
    pool = VersionedTransportPool(lambda snapshot: snapshot)
    transport = CheckedCatalogTransport(
        mock_transport=httpx.MockTransport(
            lambda request: response(
                {
                    "data": [
                        {
                            "id": "shared",
                            "pricing": {
                                "prompt": 1
                                if request.url.host == "catalog.example"
                                else 8,
                                "completion": 2,
                            },
                        }
                    ]
                }
            )
        )
    )
    try:
        for row in (captured, other):
            assert (
                list_models(
                    row.endpoint,
                    api_key=None,
                    binding=row,
                    custom_transport=transport,
                    transport=None,
                    clock=FakeClock(),
                    pool=pool,
                ).health
                == "fresh"
            )
        prices = CatalogPriceBook(pool)
        assert prices.quote(
            captured.endpoint_id, "shared", "uncached_input"
        ).unit_price == Decimal("1")
        assert prices.quote(
            other.endpoint_id, "shared", "uncached_input"
        ).unit_price == Decimal("8")
        assert prices.quote("openai", "shared", "uncached_input") is None
    finally:
        transport.close()
