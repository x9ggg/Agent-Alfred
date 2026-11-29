"""Frozen custom HTTP boundary, shared by inference and standard catalogs.

The URL retains its hostname for Host/SNI. Only BoundedConnector resolves and
connects, checking the exact sockaddr immediately before creating its socket.
"""

import ipaddress
import socket
from urllib.parse import urlsplit

import httpcore2
import httpx2

from agent_alfred.attempt_io import ModelHTTPTransport
from agent_alfred.bounded_connect import BoundedConnector

_PRIVATE_V4 = tuple(
    ipaddress.ip_network(value)
    for value in (
        "10.0.0.0/8",
        "172.16.0.0/12",
        "192.168.0.0/16",
    )
)
_ULA = ipaddress.ip_network("fc00::/7")
_WELL_KNOWN_NAT64 = ipaddress.IPv6Network("64:ff9b::/96")
_IPV4_COMPATIBLE = ipaddress.IPv6Network("::/96")
_BLOCKED_V6_TRANSITION = (
    ipaddress.IPv6Network("::ffff:0:0:0/96"),  # SIIT IPv4-translated (RFC 2765)
    ipaddress.IPv6Network("64:ff9b:1::/48"),  # Local-use NAT64 (RFC 8215)
    ipaddress.IPv6Network("2002::/16"),  # 6to4 (RFC 3056)
    ipaddress.IPv6Network("2001::/32"),  # Teredo (RFC 4380)
)
_METADATA = frozenset(
    map(
        ipaddress.ip_address,
        (
            "100.100.100.200",
            "fd00:ec2::254",
            "168.63.129.16",
        ),
    )
)


class DestinationPolicy:
    def __init__(self, scheme):
        if scheme not in {"http", "https"}:
            raise ValueError("invalid_endpoint_scheme")
        self._scheme = scheme

    def __call__(self, family, sockaddr):
        try:
            address = ipaddress.ip_address(sockaddr[0])
            if family != (socket.AF_INET if address.version == 4 else socket.AF_INET6):
                raise ValueError
            # Scope is a socket routing attribute, not part of address identity.
            # ipaddress otherwise compares scoped metadata unequal to its IP.
            if address.version == 6:
                address = ipaddress.IPv6Address(int(address))
                if address.ipv4_mapped is not None:
                    address = address.ipv4_mapped
                elif any(address in network for network in _BLOCKED_V6_TRANSITION):
                    raise ValueError
                elif address in _IPV4_COMPATIBLE and not address.is_loopback:
                    raise ValueError
                elif address in _WELL_KNOWN_NAT64:
                    embedded = ipaddress.IPv4Address(int(address) & 0xFFFFFFFF)
                    if (
                        self._scheme != "https"
                        or embedded.is_unspecified
                        or embedded.is_multicast
                        or embedded.is_link_local
                        or embedded.is_loopback
                        or embedded in _METADATA
                        or any(embedded in network for network in _PRIVATE_V4)
                        or not embedded.is_global
                    ):
                        raise ValueError
                    return
            local = address.is_loopback or (
                any(address in network for network in _PRIVATE_V4)
                if address.version == 4
                else address in _ULA
            )
            if (
                address.is_unspecified
                or address.is_multicast
                or address.is_link_local
                or address in _METADATA
                or not (local or address.is_global)
                or (self._scheme == "http" and not local)
            ):
                raise ValueError
        except ValueError, TypeError, IndexError:
            # Addresses and source environment values never enter errors.
            raise httpcore2.ConnectError("endpoint_address_forbidden") from None


class EndpointRequestPolicy:
    """One frozen destination, route, and authentication; no SDK/env headers."""

    def __init__(self, binding, *, style, path, method="POST", allow_query=False):
        self._binding = binding
        self._style = style
        self._base = httpx2.URL(binding.base_url)
        self._path = self._base.path.rstrip("/") + path
        # Encoded slashes belong to the opaque prefix, not to route joining.
        self._raw_path = self._base.raw_path.rstrip(b"/") + path.encode("ascii")
        self._method = method
        self._allow_query = allow_query

    def __call__(self, request):
        url = request.url
        if (
            (url.scheme, url.host, url.port)
            != (self._base.scheme, self._base.host, self._base.port)
            or url.raw_path.split(b"?", 1)[0] != self._raw_path
            or request.method != self._method
            or (url.query and not self._allow_query)
            or url.username
            or url.password
            or url.fragment
        ):
            raise ValueError("endpoint_request_forbidden")
        # JSON/SSE codecs need only these application headers. Reconstructing
        # them also removes unrelated client defaults/cookies and SDK env
        # custom headers, regardless of their spelling or authentication type.
        destination_headers = {}
        parsed = urlsplit(self._binding.base_url)
        if (
            parsed.scheme == "https"
            and parsed.hostname == "opencode.ai"
            and parsed.port in (None, 443)
            and parsed.path == "/zen/go/v1"
            and self._path in ("/zen/go/v1/messages", "/zen/go/v1/chat/completions")
        ):
            for name in ("user-agent", "x-opencode-session"):
                if name in request.headers:
                    destination_headers[name] = request.headers[name]
        headers = {
            "Host": url.netloc.decode("ascii"),
            "Accept": "application/json",
            "User-Agent": "agent-alfred",
            **destination_headers,
        }
        if request.method == "POST":
            headers.update(
                {
                    "Content-Type": "application/json",
                    "Content-Length": str(len(request.content)),
                }
            )
        elif request.method == "GET":
            # Catalog bytes are counted before JSON parsing. Require identity
            # so no decoder can expand a small wire body beyond that bound.
            headers["Accept-Encoding"] = "identity"
        if self._style == "anthropic":
            headers["anthropic-version"] = "2023-06-01"
        if self._binding.authentication_mode == "environment":
            key = self._binding.api_key
            if not key or not key.strip():
                raise ValueError("endpoint_unconfigured")
            if self._style == "openai":
                headers["Authorization"] = "Bearer " + key
            else:
                headers["x-api-key"] = key
        request.headers.clear()
        request.headers.update(headers)


class _BorrowedTransport(httpx2.BaseTransport):
    def __init__(self, transport):
        # Only the in-memory HTTP test seam may replace checked network IO.
        # Borrowing its client would also borrow auth, hooks, proxies, cookies.
        if isinstance(transport, ModelHTTPTransport):
            transport = transport.inner
        if not isinstance(transport, httpx2.MockTransport):
            raise ValueError("custom endpoint injection requires MockTransport")
        self._transport = transport

    def handle_request(self, request):
        return self._transport.handle_request(request)

    def close(self):
        pass


def custom_http_client(
    binding,
    *,
    style,
    path,
    rollback,
    mock_transport=None,
    method="POST",
    allow_query=False,
    connector=None,
):
    """Build into the caller's owner, including failures before SDK creation.

    Catalog callers supply an explicit bounded_http_io context through all
    response reads/pages. Model Attempts already supply that absolute budget.
    No IO occurs here. The transport has no proxy mounts and verifies TLS.
    """
    if mock_transport is None:
        raw = httpx2.HTTPTransport.__new__(httpx2.HTTPTransport)
        rollback.own(raw, lambda: raw.close() if hasattr(raw, "_pool") else None)
        raw.__init__(verify=True, trust_env=False, retries=0)
    else:
        raw = _BorrowedTransport(mock_transport)
        rollback.own(raw)
    guarded = ModelHTTPTransport(
        raw,
        connector=connector
        or BoundedConnector(
            address_policy=DestinationPolicy(urlsplit(binding.base_url).scheme)
        ),
        request_policy=EndpointRequestPolicy(
            binding,
            style=style,
            path=path,
            method=method,
            allow_query=allow_query,
        ),
        require_budget=True,
    )
    rollback.own(guarded)
    rollback.transfer(raw)
    http = httpx2.Client.__new__(httpx2.Client)
    rollback.own(http, lambda: http.close() if hasattr(http, "_transport") else None)
    http.__init__(transport=guarded, trust_env=False, follow_redirects=False)
    # Keep the transport independently: httpx marks itself closed before its
    # transport finishes cleanup, so only it can retry that unfinished work.
    return http
