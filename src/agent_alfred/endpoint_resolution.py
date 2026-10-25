"""One read-only endpoint set and immutable, credential-private bindings.

Resolution is local configuration work. It never constructs a client or sends
a request; captured bindings remain usable independently of later definitions.
"""

from __future__ import annotations

import threading
from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType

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
            "base_url": self.base_url,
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

    def rows(self, settings_snapshot=None) -> tuple[ModelEndpoint, ...]:
        return self._builtin

    def resolve(
        self,
        endpoint_id: str,
        environ: Mapping[str, str],
        *,
        settings_snapshot=None,
    ) -> EndpointBinding | None:
        endpoint = next(
            (row for row in self.rows(settings_snapshot)
             if row.endpoint_id == endpoint_id),
            None,
        )
        if endpoint is None:
            return None
        raw = environ.get(endpoint.api_key_env)
        key = raw if raw is not None and raw.strip() else None
        # This private in-memory equality value is never a public generation
        # or persisted digest. The published generation is only a counter.
        fingerprint = (endpoint.base_url, endpoint.api_key_env, key)
        with self._lock:
            previous, generation = self._generations.get(endpoint_id, (None, 0))
            if fingerprint != previous:
                generation += 1
                self._generations[endpoint_id] = (fingerprint, generation)
        return EndpointBinding(
            endpoint=endpoint,
            origin="builtin",
            display_name=endpoint.endpoint_id,
            endpoint_revision=0,
            base_url_source={"mode": "literal", "url": endpoint.base_url},
            authentication_mode="environment",
            effective_generation=str(generation),
            api_key=key,
        )


def public_endpoint_bindings(snapshot) -> dict | None:
    primary = getattr(snapshot, "primary_binding", None)
    gate = getattr(snapshot, "retrieval_gate_binding", None)
    if primary is None and gate is None:
        return None
    return {
        "schema_version": 1,
        "primary": None if primary is None else primary.public(
            snapshot.primary, "primary"
        ),
        "retrieval_gate": None if gate is None else gate.public(
            snapshot.retrieval_gate or snapshot.primary, "retrieval_gate"
        ),
    }
