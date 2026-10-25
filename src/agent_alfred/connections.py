"""Connections page DTO. Never includes full secrets; never probes."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any

from agent_alfred.catalog import CatalogState
from agent_alfred.endpoints import ModelEndpoint

NO_FREE_AUTH_PROBE = "无免费认证探针"
KEY_LENGTH_FOR_LAST4 = 8


def merge_credentials(
    process_env: Mapping[str, str], overlay: Mapping[str, str]
) -> dict[str, str]:
    """Process environment wins; overlay supplies file-only keys."""
    merged = dict(overlay)
    merged.update(process_env)
    return merged


class CredentialOverlay:
    """Startup process env + the one resolved .env path. Reread never searches."""

    def __init__(self, process_env: Mapping[str, str], dotenv_path: str | None):
        self._process = dict(process_env)
        self._path = dotenv_path
        self._overlay = self._read_file()

    @property
    def path(self) -> str | None:
        return self._path

    @property
    def can_reread(self) -> bool:
        return self._path is not None

    def values(self) -> dict[str, str]:
        return merge_credentials(self._process, self._overlay)

    def prepare(self):
        if self._path is None:
            raise RuntimeError("dotenv_unavailable")
        return self._read_file()

    def publish(self, overlay):
        self._overlay = dict(overlay)

    def reread(self) -> dict[str, str]:
        self.publish(self.prepare())
        return self.values()

    def _read_file(self) -> dict[str, str]:
        if not self._path:
            return {}
        from io import StringIO

        from dotenv.parser import parse_stream
        from dotenv.variables import parse_variables

        try:
            text = Path(self._path).read_text(encoding="utf-8")
        except FileNotFoundError:
            return {}
        values = {}
        for binding in parse_stream(StringIO(text)):
            if binding.error:
                raise ValueError("dotenv_invalid")
            if binding.key is not None and binding.value is not None:
                env = {**values, **self._process}
                values[binding.key] = "".join(
                    atom.resolve(env) for atom in parse_variables(binding.value)
                )
        return values


def _raw_key(env: Mapping[str, str], name: str) -> str | None:
    raw = env.get(name)
    if raw is None or not raw.strip():
        return None
    return raw


def _key_view(raw: str | None) -> dict[str, Any]:
    if raw is None:
        return {"configured": False, "last4": None, "masked": False}
    if len(raw) >= KEY_LENGTH_FOR_LAST4:
        return {"configured": True, "last4": raw[-4:], "masked": False}
    return {"configured": True, "last4": None, "masked": True}


def _observation(
    configured: bool, recorded: Mapping[str, Any] | None
) -> dict[str, Any]:
    if not configured:
        return {
            "state": "unconfigured",
            "checked_at": None,
            "checked_via": None,
            "reason": None,
        }
    if recorded is None:
        return {
            "state": "configured_untested",
            "checked_at": None,
            "checked_via": None,
            "reason": None,
        }
    return {
        "state": recorded.get("state", "configured_untested"),
        "checked_at": recorded.get("checked_at"),
        "checked_via": recorded.get("checked_via"),
        "reason": recorded.get("reason"),
    }


def _catalog_view(state: CatalogState | None) -> dict[str, Any]:
    if state is None:
        return {
            "health": "unfetched",
            "last_success_at": None,
            "last_error": None,
            "retry_at": None,
        }
    return {
        "health": state.health,
        "last_success_at": state.last_success_at,
        "last_error": state.last_error,
        "retry_at": state.retry_at,
    }


def _auth_probe_view(endpoint: ModelEndpoint) -> dict[str, Any]:
    if endpoint.auth_probe is None:
        return {"available": False, "label": NO_FREE_AUTH_PROBE}
    return {"available": True, "label": None}


def project_connections(
    *,
    endpoints: tuple[ModelEndpoint, ...],
    env: Mapping[str, str],
    overlay: Mapping[str, str],
    observations: Mapping[str, Mapping[str, Any]],
    catalogs: Mapping[str, CatalogState],
    bindings: Mapping | None = None,
    settings_snapshot=None,
    application_states: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    credentials = merge_credentials(env, overlay)
    rows = []
    for endpoint in endpoints:
        binding = (bindings or {}).get(endpoint.endpoint_id)
        raw = (
            _raw_key(credentials, endpoint.api_key_env)
            if binding is None
            else binding.api_key
        )
        key = _key_view(raw)
        configured = key["configured"] if binding is None else binding.configured
        custom = (
            None
            if settings_snapshot is None
            else settings_snapshot.endpoint(endpoint.endpoint_id)
        )
        definition = (
            custom.definition.public()
            if custom is not None
            else {
                "display_name": endpoint.endpoint_id,
                "base_url_source": {"mode": "literal", "url": endpoint.base_url},
                "authentication": {
                    "mode": "environment",
                    "variable": endpoint.api_key_env,
                },
                "catalog_kind": "anthropic"
                if endpoint.endpoint_id == "anthropic"
                else "openai",
            }
        )
        blockers = []
        if settings_snapshot is not None:
            for pin in settings_snapshot.pins:
                if pin.endpoint_id != endpoint.endpoint_id:
                    continue
                assignments = settings_snapshot.assignments
                slots = [
                    slot
                    for slot in ("primary", "retrieval_gate")
                    if (ref := getattr(assignments, slot)) is not None
                    and (ref.endpoint_id, ref.model_id) == pin.key
                ]
                blockers.append(
                    {
                        "model_id": pin.model_id,
                        "pinned": True,
                        "assignment_slots": slots,
                    }
                )
        rows.append(
            {
                "endpoint_id": endpoint.endpoint_id,
                "base_url": endpoint.base_url
                if binding is None
                else binding.base_url or None,
                "catalog_url": endpoint.catalog_url,
                "api_key_env": endpoint.api_key_env,
                "key": key,
                "origin": endpoint.origin,
                "definition": definition,
                "endpoint_revision": 0 if custom is None else custom.endpoint_revision,
                "configured": configured,
                "configuration_issue": None
                if binding is None
                else binding.configuration_issue,
                "application_state": (application_states or {}).get(
                    endpoint.endpoint_id, "applied"
                ),
                "deletion_blockers": blockers,
                "observation": _observation(
                    configured, observations.get(endpoint.endpoint_id)
                ),
                "catalog": {
                    **_catalog_view(catalogs.get(endpoint.endpoint_id)),
                    "enabled": endpoint.catalog_kind != "disabled",
                },
                "auth_probe": _auth_probe_view(endpoint),
            }
        )
    return {"endpoints": rows}
