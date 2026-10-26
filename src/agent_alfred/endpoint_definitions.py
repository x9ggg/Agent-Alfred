"""User declarations for model endpoints. No credentials or network work."""

from __future__ import annotations

import hashlib
import ipaddress
import json
import re
from dataclasses import dataclass
from urllib.parse import urlsplit, urlunsplit

_VARIABLE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z", re.ASCII)
_CUSTOM_ID = re.compile(r"custom-[0-9a-f]{32}\Z", re.ASCII)


class InvalidEndpointDefinition(ValueError):
    """Only safe field names/reasons cross the HTTP boundary."""

    def __init__(self, field: str):
        super().__init__("invalid_endpoint_definition")
        self.field = field


def variable_name(value: object) -> str:
    if type(value) is not str or not _VARIABLE.fullmatch(value):
        raise InvalidEndpointDefinition("variable")
    return value


def normalize_base_url(value: object) -> str:
    """Validate without resolving. Actual connect policy is a transport concern."""
    import httpx2

    if (
        type(value) is not str
        or not value
        or any(char.isspace() or ord(char) < 32 for char in value)
        or "\\" in value
    ):
        raise InvalidEndpointDefinition("base_url_source")
    try:
        parts = urlsplit(value)
        host = parts.hostname
        port = parts.port
        if (
            parts.scheme not in {"http", "https"}
            or not host
            or parts.username is not None
            or parts.password is not None
            or "?" in value
            or "#" in value
            or "%" in parts.netloc
            or (port is not None and not 1 <= port <= 65535)
        ):
            raise ValueError
        try:
            address = ipaddress.ip_address(host)
        except ValueError:
            # Use the same IDNA interpretation as the HTTP/SDK boundary.
            # Python's legacy codec can change ß/ς into another hostname.
            hostname = httpx2.URL(host=host).raw_host.decode("ascii")
            if re.fullmatch(
                r"(?:0x[0-9a-f]+|[0-9]+)(?:\.(?:0x[0-9a-f]+|[0-9]+))*",
                hostname.rstrip("."),
            ):
                # getaddrinfo accepts platform-dependent short/octal/hex IP
                # spellings. Require an unambiguous canonical IP or DNS name.
                raise ValueError
            if not all(
                re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label)
                for label in hostname.removesuffix(".").split(".")
            ):
                raise ValueError
        else:
            hostname = (
                f"[{address.compressed}]" if address.version == 6 else str(address)
            )
        netloc = hostname + (f":{port}" if port is not None else "")
        return urlunsplit((parts.scheme, netloc, parts.path.rstrip("/"), "", ""))
    except (ValueError, UnicodeError, httpx2.InvalidURL):
        # InvalidURL includes its input; only our bounded field error escapes.
        raise InvalidEndpointDefinition("base_url_source") from None


@dataclass(frozen=True)
class BaseURLSource:
    mode: str
    url: str | None = None
    variable: str | None = None

    def public(self) -> dict:
        return {
            "mode": self.mode,
            **(
                {"url": self.url}
                if self.mode == "literal"
                else {"variable": self.variable}
            ),
        }


@dataclass(frozen=True)
class EndpointAuthentication:
    mode: str
    variable: str | None = None

    def public(self) -> dict:
        return {
            "mode": self.mode,
            **({"variable": self.variable} if self.mode == "environment" else {}),
        }


@dataclass(frozen=True)
class EndpointDefinition:
    display_name: str
    base_url_source: BaseURLSource
    authentication: EndpointAuthentication
    catalog_kind: str = "disabled"

    def public(self) -> dict:
        return {
            "display_name": self.display_name,
            "base_url_source": self.base_url_source.public(),
            "authentication": self.authentication.public(),
            "catalog_kind": self.catalog_kind,
        }

    @property
    def fingerprint(self) -> str:
        data = json.dumps(
            self.public(), ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        return hashlib.sha256(data).hexdigest()


def parse_definition(raw: object) -> EndpointDefinition:
    if not isinstance(raw, dict) or set(raw) - {
        "display_name",
        "base_url_source",
        "authentication",
        "catalog_kind",
    }:
        raise InvalidEndpointDefinition("definition")
    name = raw.get("display_name")
    if type(name) is not str or not name.strip():
        raise InvalidEndpointDefinition("display_name")
    source = raw.get("base_url_source")
    if not isinstance(source, dict):
        raise InvalidEndpointDefinition("base_url_source")
    if source.get("mode") == "literal" and set(source) == {"mode", "url"}:
        base = BaseURLSource("literal", url=normalize_base_url(source["url"]))
    elif source.get("mode") == "environment" and set(source) == {"mode", "variable"}:
        base = BaseURLSource("environment", variable=variable_name(source["variable"]))
    else:
        raise InvalidEndpointDefinition("base_url_source")
    auth = raw.get("authentication")
    if not isinstance(auth, dict):
        raise InvalidEndpointDefinition("authentication")
    if auth.get("mode") == "none" and set(auth) == {"mode"}:
        authentication = EndpointAuthentication("none")
    elif auth.get("mode") == "environment" and set(auth) == {"mode", "variable"}:
        authentication = EndpointAuthentication(
            "environment", variable=variable_name(auth["variable"])
        )
    else:
        raise InvalidEndpointDefinition("authentication")
    catalog = raw.get("catalog_kind", "disabled")
    if type(catalog) is not str or catalog not in {"disabled", "openai", "anthropic"}:
        raise InvalidEndpointDefinition("catalog_kind")
    return EndpointDefinition(name.strip(), base, authentication, catalog)


def custom_endpoint_id(value: object) -> str:
    if type(value) is not str or not _CUSTOM_ID.fullmatch(value):
        raise InvalidEndpointDefinition("endpoint_id")
    return value


def create_request_id(value: object) -> str:
    if (
        type(value) is not str
        or not value
        or len(value) > 128
        or not re.fullmatch(r"[A-Za-z0-9_.:-]+", value, re.ASCII)
    ):
        raise InvalidEndpointDefinition("request_id")
    return value


@dataclass(frozen=True)
class CustomEndpoint:
    endpoint_id: str
    endpoint_revision: int
    definition: EndpointDefinition


@dataclass(frozen=True)
class CreationReceipt:
    request_id: str
    definition_fingerprint: str
    endpoint_id: str


@dataclass(frozen=True)
class DeletedEndpoint:
    endpoint_id: str
    endpoint_revision: int
    display_name: str
    deleted_at: str
