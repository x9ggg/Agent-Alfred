"""One read-only endpoint set and immutable, credential-private bindings.

Resolution is local configuration work. It never constructs a client or sends
a request; captured bindings remain usable independently of later definitions.
"""

from __future__ import annotations

import threading
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from types import MappingProxyType

from agent_alfred.endpoint_definitions import (
    InvalidEndpointDefinition,
    normalize_base_url,
)
from agent_alfred.endpoints import ModelEndpoint, list_endpoints


@dataclass(frozen=True)
class EndpointBinding:
    endpoint: ModelEndpoint = field(repr=False)
    origin: str
    display_name: str
    endpoint_revision: int
    base_url_source: Mapping[str, str]
    authentication_mode: str
    effective_generation: str
    api_key: str | None = field(repr=False)
    configured: bool = True
    configuration_issue: str | None = None

    def __post_init__(self):
        object.__setattr__(
            self, "base_url_source", MappingProxyType(dict(self.base_url_source))
        )

    @property
    def endpoint_id(self) -> str:
        return self.endpoint.endpoint_id

    @property
    def base_url(self) -> str:
        return self.endpoint.base_url

    @property
    def api_key_env(self) -> str:
        return self.endpoint.api_key_env

    def public(self, assignment, role: str) -> dict:
        """An allowlisted provenance record: no credential or fingerprint."""
        return {
            "role": role,
            "model_id": assignment.model_id,
            "wire_style": assignment.wire_style,
            "origin": self.origin,
            "endpoint_id": self.endpoint_id,
            "display_name": self.display_name,
            "endpoint_revision": self.endpoint_revision,
            "base_url": self.base_url or None,
            "base_url_source": dict(self.base_url_source),
            "authentication_mode": self.authentication_mode,
            "effective_generation": self.effective_generation,
        }


class EndpointRegistry:
    """The common endpoint lookup used by configuration and its consumers."""

    def __init__(self, endpoints=None):
        self._builtin = list_endpoints() if endpoints is None else tuple(endpoints)
        self._lock = threading.Lock()
        self._generations: dict[str, tuple[object, int]] = {}
        self._redactor = None

    def bind_redactor(self, redactor) -> None:
        self._redactor = redactor

    def checkpoint(self):
        with self._lock:
            return dict(self._generations)

    def restore(self, checkpoint) -> None:
        with self._lock:
            self._generations = dict(checkpoint)

    def retire(self, endpoint_id: str) -> None:
        """Drop one deleted identity's private cache; Redactor keeps old secrets."""
        with self._lock:
            self._generations.pop(endpoint_id, None)

    def rows(self, settings_snapshot=None) -> tuple[ModelEndpoint, ...]:
        custom = () if settings_snapshot is None else settings_snapshot.custom_endpoints
        return self._builtin + tuple(
            ModelEndpoint(
                row.endpoint_id,
                row.definition.base_url_source.url or "",
                row.definition.authentication.variable or "",
                origin="custom",
                catalog_kind=row.definition.catalog_kind,
            )
            for row in custom
        )

    def resolve(
        self,
        endpoint_id: str,
        environ: Mapping[str, str],
        *,
        settings_snapshot=None,
        advance: bool = True,
    ) -> EndpointBinding | None:
        endpoint = next(
            (
                row
                for row in self.rows(settings_snapshot)
                if row.endpoint_id == endpoint_id
            ),
            None,
        )
        if endpoint is None:
            return None
        custom = (
            None
            if settings_snapshot is None
            else settings_snapshot.endpoint(endpoint_id)
        )
        definition = None if custom is None else custom.definition
        source = (
            {"mode": "literal", "url": endpoint.base_url}
            if definition is None
            else definition.base_url_source.public()
        )
        mode = "environment" if definition is None else definition.authentication.mode
        raw = None if mode == "none" else environ.get(endpoint.api_key_env)
        key = raw if raw is not None and raw.strip() else None
        if self._redactor is not None:
            self._redactor.remember(key, credential=True)
        issue = None
        if definition is not None:
            address = definition.base_url_source.url
            if source["mode"] == "environment":
                address = environ.get(source["variable"])
            if address is None or not address.strip():
                address, issue = "", "base_url_missing"
            else:
                try:
                    address = normalize_base_url(address)
                except InvalidEndpointDefinition:
                    address, issue = "", "base_url_invalid"
            endpoint = replace(endpoint, base_url=address)
        if not issue and mode == "environment" and key is None:
            issue = "credential_missing"
        # This private in-memory equality value is never a public generation
        # or persisted digest. The published generation is only a counter.
        fingerprint = (
            endpoint.base_url,
            tuple(source.items()),
            mode,
            endpoint.api_key_env,
            key,
            issue,
        )
        with self._lock:
            previous, generation = self._generations.get(endpoint_id, (None, 0))
            if fingerprint != previous:
                generation += 1
                if advance:
                    self._generations[endpoint_id] = (fingerprint, generation)
        return EndpointBinding(
            endpoint=endpoint,
            origin=endpoint.origin,
            display_name=endpoint.endpoint_id
            if definition is None
            else definition.display_name,
            endpoint_revision=0 if custom is None else custom.endpoint_revision,
            base_url_source=source,
            authentication_mode=mode,
            effective_generation=str(generation),
            api_key=key,
            configured=issue is None,
            configuration_issue=issue,
        )


def public_endpoint_bindings(snapshot) -> dict | None:
    primary = getattr(snapshot, "primary_binding", None)
    gate = getattr(snapshot, "retrieval_gate_binding", None)
    if primary is None and gate is None:
        return None
    return {
        "schema_version": 1,
        "primary": None
        if primary is None
        else primary.public(snapshot.primary, "primary"),
        "retrieval_gate": None
        if gate is None
        else gate.public(snapshot.retrieval_gate or snapshot.primary, "retrieval_gate"),
    }
