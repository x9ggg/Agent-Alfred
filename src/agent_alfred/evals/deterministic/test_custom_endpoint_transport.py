"""Actual SDK dispatch and controlled destination evidence; no external IO."""

import socket
from dataclasses import replace

import httpx2 as httpx
import pytest

from agent_alfred.clock import FakeClock
from agent_alfred.endpoint_definitions import (
    CreationReceipt,
    CustomEndpoint,
    parse_definition,
)
from agent_alfred.endpoint_factory import EndpointClientFactory
from agent_alfred.model import ModelRef, ModelRequest
from agent_alfred.runtime.config import StoreBackedSnapshotProvider
from agent_alfred.runtime.model_settings import (
    Assignments,
    ModelSettingsStore,
    PinRecord,
)
from agent_alfred.settings import Settings

ENDPOINT = "custom-" + "a" * 32
SECRET = "frozen-custom-credential"


def captured(
    tmp_path,
    style,
    *,
    authentication="environment",
    url="https://models.example/prefix/v1",
):
    store = ModelSettingsStore(tmp_path / "models.json")
    definition = parse_definition(
        dict(
            display_name="my destination",
            base_url_source=dict(mode="literal", url=url),
            authentication=dict(mode="none")
            if authentication == "none"
            else dict(mode="environment", variable="ARBITRARY_SECRET_NAME"),
        )
    )
    store.mutate(
        0,
        lambda snap: replace(
            snap,
            custom_endpoints=(CustomEndpoint(ENDPOINT, 1, definition),),
            create_receipts=(
                CreationReceipt("synthetic", definition.fingerprint, ENDPOINT),
            ),
            pins=snap.pins + (PinRecord(ENDPOINT, "Opaque/Case", style),),
            assignments=Assignments(ModelRef(ENDPOINT, "Opaque/Case")),
        ),
    )
    provider = StoreBackedSnapshotProvider(
        store,
        Settings(),
        environ={"ARBITRARY_SECRET_NAME": SECRET},
    )
    return provider.capture()


def answer(style):
    if style == "openai":
        return dict(
            id="c", choices=[dict(message=dict(content="ok"), finish_reason="stop")]
        )
    return dict(
        id="m",
        type="message",
        role="assistant",
        model="Opaque/Case",
        content=[dict(type="text", text="ok")],
        stop_reason="end_turn",
        usage={},
    )


@pytest.mark.parametrize(
    "style,path", [("openai", "/chat/completions"), ("anthropic", "/messages")]
)
@pytest.mark.parametrize("mode", ["environment", "none"])
def test_real_sdk_uses_frozen_single_auth_and_discards_sdk_environment_defaults(
    tmp_path,
    monkeypatch,
    style,
    path,
    mode,
):
    for name in (
        "OPENAI_API_KEY",
        "OPENAI_ADMIN_KEY",
        "ANTHROPIC_API_KEY",
        "ANTHROPIC_AUTH_TOKEN",
    ):
        monkeypatch.setenv(name, "unrelated-default-secret")
    for name in ("OPENAI_CUSTOM_HEADERS", "ANTHROPIC_CUSTOM_HEADERS"):
        monkeypatch.setenv(
            name,
            "Authorization: Bearer wrong\nx-api-key: wrong\n"
            "X-Leak: unowned-secret\nUser-Agent: unowned-secret",
        )
    seen = []

    def send(request):
        seen.append(request)
        return httpx.Response(200, json=answer(style))

    with httpx.Client(
        transport=httpx.MockTransport(send), headers={"X-Client-Leak": "wrong"}
    ) as http:
        factory = EndpointClientFactory(clock=FakeClock(), http_client=http)
        snapshot = captured(tmp_path, style, authentication=mode)
        result = factory.create(snapshot).respond(
            ModelRequest(ModelRef(ENDPOINT, "Opaque/Case"), None, ())
        )
        assert result.response.blocks[0].text == "ok"
        factory.close()
        assert not http.is_closed
    assert len(seen) == 1 and seen[0].url.path == "/prefix/v1" + path
    headers = seen[0].headers
    assert "x-leak" not in headers and "x-client-leak" not in headers
    assert "unowned-secret" not in str(
        headers
    ) and "unrelated-default-secret" not in str(headers)
    if mode == "none":
        assert "authorization" not in headers and "x-api-key" not in headers
    elif style == "openai":
        assert (
            headers["authorization"] == "Bearer " + SECRET
            and "x-api-key" not in headers
        )
    else:
        assert headers["x-api-key"] == SECRET and "authorization" not in headers
    if style == "anthropic":
        assert headers["anthropic-version"] == "2023-06-01"
    assert SECRET not in repr(snapshot) and "unowned-secret" not in repr(snapshot)


@pytest.mark.parametrize(
    "scheme,address,allowed",
    [
        ("http", "127.0.0.1", True),
        ("http", "10.20.30.40", True),
        ("http", "172.31.0.1", True),
        ("http", "192.168.1.1", True),
        ("http", "::1", True),
        ("http", "fd12::1", True),
        ("http", "::ffff:10.1.2.3", True),
        ("https", "8.8.8.8", True),
        ("https", "2606:4700:4700::1111", True),
        ("https", "192.168.1.1", True),
        ("http", "8.8.8.8", False),
        ("http", "192.0.2.1", False),
        ("https", "0.0.0.0", False),
        ("https", "::", False),
        ("https", "224.0.0.1", False),
        ("https", "ff02::1", False),
        ("https", "169.254.169.254", False),
        ("https", "fe80::1", False),
        ("https", "fd00:ec2::254", False),
        ("https", "fd00:ec2::254%1", False),
        ("https", "100.100.100.200", False),
        ("https", "::ffff:169.254.169.254", False),
        ("https", "::ffff:100.100.100.200", False),
    ],
)
def test_checked_connector_connects_only_the_validated_numeric_sockaddr(
    scheme, address, allowed
):
    import httpcore2

    from agent_alfred.attempt_io import AttemptIOBudget
    from agent_alfred.bounded_connect import BoundedConnector
    from agent_alfred.custom_http import DestinationPolicy

    calls, opened, connected, closed = [], [], [], []
    family = socket.AF_INET6 if ":" in address else socket.AF_INET
    sockaddr = (address, 8080, 0, 0) if family == socket.AF_INET6 else (address, 8080)

    class Resolver:
        def resolve(self, host, port, budget):
            calls.append((host, port))
            return [(family, socket.SOCK_STREAM, socket.IPPROTO_TCP, sockaddr)]

    class Socket:
        def __init__(self, *args):
            opened.append(args)

        def setsockopt(self, *args):
            pass

        def settimeout(self, value):
            assert 0 < value <= 5

        def connect(self, value):
            connected.append(value)

        def close(self):
            closed.append(True)

    connector = BoundedConnector(
        resolver=Resolver(),
        socket_factory=Socket,
        address_policy=DestinationPolicy(scheme),
    )
    if allowed:
        stream = connector.connect_tcp(
            "friendly.example", 8080, budget=AttemptIOBudget(FakeClock(), 5)
        )
        stream.close()
        assert connected == [sockaddr] and len(opened) == 1 and closed == [True]
    else:
        with pytest.raises(httpcore2.ConnectError, match="endpoint_address_forbidden"):
            connector.connect_tcp(
                "friendly.example", 8080, budget=AttemptIOBudget(FakeClock(), 5)
            )
        assert opened == connected == closed == []
    assert calls == [("friendly.example", 8080)]


def test_direct_http_boundary_has_no_proxy_redirect_or_unbudgeted_dispatch(
    tmp_path, monkeypatch
):
    from agent_alfred.attempt_io import AttemptIOBudget, bounded_http_io
    from agent_alfred.custom_http import custom_http_client
    from agent_alfred.resource_rollback import ResumableRollback

    monkeypatch.setenv("HTTP_PROXY", "http://proxy.invalid:1234")
    monkeypatch.setenv("HTTPS_PROXY", "http://proxy.invalid:1234")
    config = captured(tmp_path, "openai", authentication="none")
    sent = []

    def redirect(request):
        sent.append(request)
        return httpx.Response(
            307, headers={"location": "http://169.254.169.254/stolen"}
        )

    owner = ResumableRollback()
    http = custom_http_client(
        config.primary_binding,
        style="openai",
        path="/models",
        method="GET",
        rollback=owner,
        mock_transport=httpx.MockTransport(redirect),
    )
    try:
        assert not http.follow_redirects and not http._trust_env and not http._mounts
        with pytest.raises(RuntimeError, match="absolute IO budget"):
            http.get(config.primary_binding.base_url + "/models")
        assert sent == []
        with bounded_http_io(AttemptIOBudget(FakeClock(), 5)):
            result = http.get(config.primary_binding.base_url + "/models")
            assert result.status_code == 307
            for url in (
                "https://other.example/models",
                "http://models.example/prefix/v1/models",
                config.primary_binding.base_url + "/messages",
            ):
                with pytest.raises(ValueError, match="endpoint_request_forbidden"):
                    http.get(url)
        assert len(sent) == 1
    finally:
        owner.close()


def test_resolver_rebinding_is_checked_on_each_connection(tmp_path):
    import httpcore2

    from agent_alfred.attempt_io import AttemptIOBudget
    from agent_alfred.bounded_connect import BoundedConnector
    from agent_alfred.custom_http import DestinationPolicy

    class Resolver:
        def __init__(self):
            self.count = 0

        def resolve(self, host, port, budget):
            self.count += 1
            ip = "127.0.0.1" if self.count == 1 else "169.254.169.254"
            return [
                (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, (ip, port))
            ]

    seen = []

    class Socket:
        def __init__(self, *args):
            pass

        def setsockopt(self, *args):
            pass

        def settimeout(self, timeout):
            pass

        def connect(self, address):
            seen.append(address)

        def close(self):
            pass

    connector = BoundedConnector(
        resolver=Resolver(),
        socket_factory=Socket,
        address_policy=DestinationPolicy("http"),
    )
    connector.connect_tcp(
        "rebound.example", 80, budget=AttemptIOBudget(FakeClock(), 5)
    ).close()
    with pytest.raises(httpcore2.ConnectError, match="endpoint_address_forbidden"):
        connector.connect_tcp(
            "rebound.example", 80, budget=AttemptIOBudget(FakeClock(), 5)
        )
    assert seen == [("127.0.0.1", 80)]
