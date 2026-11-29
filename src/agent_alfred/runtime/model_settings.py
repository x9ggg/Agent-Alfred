"""Durable model pins and assignments. Host-exclusive; ADR-0022 writes."""

from __future__ import annotations

import json
import threading
from collections.abc import Callable
from dataclasses import dataclass, replace
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Literal

from agent_alfred.endpoint_definitions import (
    CreationReceipt,
    CustomEndpoint,
    DeletedEndpoint,
    InvalidEndpointDefinition,
    create_request_id,
    custom_endpoint_id,
    parse_definition,
)
from agent_alfred.model import ModelRef
from agent_alfred.pricing import BILLING, UserPriceOverride
from agent_alfred.settings import DEFAULT_ENDPOINT_ID, DEFAULT_MODEL_ID

CURRENT_SCHEMA_VERSION = 2
MAX_SETTINGS_BYTES = 1024 * 1024
SettingsStatus = Literal[
    "ok", "settings_invalid", "settings_schema_newer", "settings_write_uncertain"
]


class ModelSettingsError(Exception):
    """A settings load or mutate that must not write."""

    def __init__(
        self,
        code: str,
        cause: str | None = None,
        *,
        save_state: str = "not_saved",
        application_state: str = "not_applied",
        **details,
    ):
        super().__init__(code if cause is None else f"{code}:{cause}")
        self.code = code
        self.cause = cause
        self.save_state = save_state
        self.application_state = application_state
        self.details = details


@dataclass(frozen=True)
class PinRecord:
    endpoint_id: str
    model_id: str
    wire_style_override: str | None = None
    price_override: UserPriceOverride | None = None
    display_name: str | None = None

    @property
    def key(self) -> tuple[str, str]:
        return (self.endpoint_id, self.model_id)


@dataclass(frozen=True)
class Assignments:
    primary: ModelRef
    retrieval_gate: ModelRef | None = None


@dataclass(frozen=True)
class ModelSettingsSnapshot:
    schema_version: int
    revision: int
    pins: tuple[PinRecord, ...]
    assignments: Assignments
    status: SettingsStatus = "ok"
    custom_endpoints: tuple[CustomEndpoint, ...] = ()
    deleted_endpoints: tuple[DeletedEndpoint, ...] = ()
    create_receipts: tuple[CreationReceipt, ...] = ()

    def pin(self, endpoint_id: str, model_id: str) -> PinRecord | None:
        key = (endpoint_id, model_id)
        for record in self.pins:
            if record.key == key:
                return record
        return None

    def endpoint(self, endpoint_id: str) -> CustomEndpoint | None:
        return next(
            (row for row in self.custom_endpoints if row.endpoint_id == endpoint_id),
            None,
        )

    def receipt(self, request_id: str) -> CreationReceipt | None:
        return next(
            (row for row in self.create_receipts if row.request_id == request_id), None
        )

    def deletion_blockers(self, endpoint_id: str) -> list[dict]:
        return endpoint_deletion_blockers(self, endpoint_id)


def endpoint_deletion_blockers(snapshot, endpoint_id: str) -> list[dict]:
    """Explain every pin and explicit assignment, using the write snapshot."""
    models = dict.fromkeys(
        row.model_id for row in snapshot.pins if row.endpoint_id == endpoint_id
    )
    for slot in ("primary", "retrieval_gate"):
        ref = getattr(snapshot.assignments, slot)
        if ref is not None and ref.endpoint_id == endpoint_id:
            models.setdefault(ref.model_id, None)
    return [
        {
            "model_id": model_id,
            "pinned": snapshot.pin(endpoint_id, model_id) is not None,
            "assignment_slots": [
                slot
                for slot in ("primary", "retrieval_gate")
                if (ref := getattr(snapshot.assignments, slot)) is not None
                and (ref.endpoint_id, ref.model_id) == (endpoint_id, model_id)
            ],
        }
        for model_id in models
    ]


@dataclass(frozen=True)
class _Fingerprint:
    exists: bool
    digest: str | None


def _first_snapshot() -> ModelSettingsSnapshot:
    primary = ModelRef(DEFAULT_ENDPOINT_ID, DEFAULT_MODEL_ID)
    return ModelSettingsSnapshot(
        schema_version=CURRENT_SCHEMA_VERSION,
        revision=0,
        pins=(PinRecord(DEFAULT_ENDPOINT_ID, DEFAULT_MODEL_ID),),
        assignments=Assignments(primary=primary, retrieval_gate=None),
    )


def _pin_keys(pins: tuple[PinRecord, ...]) -> set[tuple[str, str]]:
    return {record.key for record in pins}


def _ref_key(ref: ModelRef) -> tuple[str, str]:
    return (ref.endpoint_id, ref.model_id)


def _validate_pin_record(pin: object) -> None:
    if not isinstance(pin, PinRecord):
        raise ModelSettingsError("settings_invalid")
    if type(pin.endpoint_id) is not str or not pin.endpoint_id.strip():
        raise ModelSettingsError("settings_invalid")
    if type(pin.model_id) is not str or not pin.model_id.strip():
        raise ModelSettingsError("settings_invalid")
    if pin.wire_style_override is not None and (
        type(pin.wire_style_override) is not str
        or pin.wire_style_override not in {"openai", "anthropic"}
    ):
        raise ModelSettingsError("settings_invalid")
    if pin.display_name is not None and type(pin.display_name) is not str:
        raise ModelSettingsError("settings_invalid")
    if pin.price_override is not None:
        if not isinstance(pin.price_override, UserPriceOverride):
            raise ModelSettingsError("settings_invalid")
        for dimension, _token in BILLING:
            value = pin.price_override.explicit(dimension)
            if value is not None and (
                type(value) is not Decimal or not value.is_finite() or value < 0
            ):
                raise ModelSettingsError("settings_invalid")


def _validate_snapshot(snapshot: ModelSettingsSnapshot) -> None:
    for pin in snapshot.pins:
        _validate_pin_record(pin)
    keys = _pin_keys(snapshot.pins)
    if len(keys) != len(snapshot.pins):
        raise ModelSettingsError("settings_invalid")
    if _ref_key(snapshot.assignments.primary) not in keys:
        raise ModelSettingsError("settings_invalid")
    gate = snapshot.assignments.retrieval_gate
    if gate is not None and _ref_key(gate) not in keys:
        raise ModelSettingsError("settings_invalid")
    try:
        for row in (*snapshot.custom_endpoints, *snapshot.deleted_endpoints):
            custom_endpoint_id(row.endpoint_id)
            if type(row.endpoint_revision) is not int or row.endpoint_revision < 1:
                raise ModelSettingsError("settings_invalid")
        for row in snapshot.custom_endpoints:
            if parse_definition(row.definition.public()) != row.definition:
                raise ModelSettingsError("settings_invalid")
        for row in snapshot.create_receipts:
            custom_endpoint_id(row.endpoint_id)
            create_request_id(row.request_id)
            if (
                type(row.definition_fingerprint) is not str
                or len(row.definition_fingerprint) != 64
                or any(c not in "0123456789abcdef" for c in row.definition_fingerprint)
            ):
                raise ModelSettingsError("settings_invalid")
    except InvalidEndpointDefinition as exc:
        raise ModelSettingsError("settings_invalid") from exc
    active = [row.endpoint_id for row in snapshot.custom_endpoints]
    deleted = [row.endpoint_id for row in snapshot.deleted_endpoints]
    requests = [row.request_id for row in snapshot.create_receipts]
    identities = active + deleted
    if len(set(identities)) != len(identities) or len(set(requests)) != len(requests):
        raise ModelSettingsError("settings_invalid")
    if any(row.endpoint_id not in identities for row in snapshot.create_receipts):
        raise ModelSettingsError("settings_invalid")
    if set(identities) != {row.endpoint_id for row in snapshot.create_receipts}:
        raise ModelSettingsError("settings_invalid")
    if len(snapshot.create_receipts) != len(identities):
        raise ModelSettingsError("settings_invalid")
    if any(pin.endpoint_id in deleted for pin in snapshot.pins):
        raise ModelSettingsError("settings_invalid")


def _decimal_field(raw: object) -> Decimal:
    if isinstance(raw, bool) or not isinstance(raw, (str, int)):
        raise ModelSettingsError("settings_invalid")
    try:
        value = Decimal(raw)
    except (InvalidOperation, ValueError) as exc:
        raise ModelSettingsError("settings_invalid") from exc
    if not value.is_finite() or value < 0:
        raise ModelSettingsError("settings_invalid")
    return value


def _parse_price_override(raw: object) -> UserPriceOverride | None:
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise ModelSettingsError("settings_invalid")
    fields: dict[str, Decimal | None] = {}
    for dimension, _token in BILLING:
        if dimension not in raw:
            continue
        value = raw[dimension]
        if value is None:
            continue
        fields[dimension] = _decimal_field(value)
    if not fields:
        return None
    return UserPriceOverride(**fields)


def _parse_ref(raw: object) -> ModelRef:
    if not isinstance(raw, dict):
        raise ModelSettingsError("settings_invalid")
    endpoint_id = raw.get("endpoint_id")
    model_id = raw.get("model_id")
    if type(endpoint_id) is not str or not endpoint_id:
        raise ModelSettingsError("settings_invalid")
    if type(model_id) is not str or not model_id:
        raise ModelSettingsError("settings_invalid")
    return ModelRef(endpoint_id, model_id)


def _parse_pin(raw: object) -> PinRecord:
    if not isinstance(raw, dict):
        raise ModelSettingsError("settings_invalid")
    endpoint_id = raw.get("endpoint_id")
    model_id = raw.get("model_id")
    if type(endpoint_id) is not str or not endpoint_id:
        raise ModelSettingsError("settings_invalid")
    if type(model_id) is not str or not model_id:
        raise ModelSettingsError("settings_invalid")
    style = raw.get("wire_style_override")
    if style is not None and (type(style) is not str or not style):
        raise ModelSettingsError("settings_invalid")
    name = raw.get("display_name")
    if name is not None and type(name) is not str:
        raise ModelSettingsError("settings_invalid")
    return PinRecord(
        endpoint_id,
        model_id,
        wire_style_override=style,
        price_override=_parse_price_override(raw.get("price_override")),
        display_name=name,
    )


def _parse_payload(payload: dict[str, Any]) -> ModelSettingsSnapshot:
    schema_version = payload.get("schema_version")
    if type(schema_version) is not int:
        raise ModelSettingsError("settings_invalid")
    if schema_version > CURRENT_SCHEMA_VERSION:
        raise ModelSettingsError("settings_schema_newer")
    if schema_version not in {1, CURRENT_SCHEMA_VERSION}:
        raise ModelSettingsError("settings_invalid")
    if schema_version == 2 and set(payload) != {
        "schema_version",
        "revision",
        "pins",
        "assignments",
        "custom_endpoints",
        "deleted_endpoints",
        "create_receipts",
    }:
        raise ModelSettingsError("settings_invalid")
    revision = payload.get("revision")
    if type(revision) is not int or revision < 1:
        raise ModelSettingsError("settings_invalid")
    raw_pins = payload.get("pins")
    if not isinstance(raw_pins, list) or not raw_pins:
        raise ModelSettingsError("settings_invalid")
    pins = tuple(_parse_pin(item) for item in raw_pins)
    raw_assignments = payload.get("assignments")
    if not isinstance(raw_assignments, dict):
        raise ModelSettingsError("settings_invalid")
    primary = _parse_ref(raw_assignments.get("primary"))
    raw_gate = raw_assignments.get("retrieval_gate")
    gate = None if raw_gate is None else _parse_ref(raw_gate)
    snapshot = ModelSettingsSnapshot(
        schema_version=schema_version,
        revision=revision,
        pins=pins,
        assignments=Assignments(primary=primary, retrieval_gate=gate),
        **(_parse_endpoint_collections(payload) if schema_version == 2 else {}),
    )
    _validate_snapshot(snapshot)
    return snapshot


def _parse_endpoint_collections(payload: dict) -> dict:
    fields = ("custom_endpoints", "deleted_endpoints", "create_receipts")
    if any(type(payload.get(name)) is not list for name in fields):
        raise ModelSettingsError("settings_invalid")
    try:
        active = []
        for row in payload["custom_endpoints"]:
            if not isinstance(row, dict) or set(row) != {
                "endpoint_id",
                "endpoint_revision",
                "definition",
            }:
                raise ModelSettingsError("settings_invalid")
            active.append(
                CustomEndpoint(
                    custom_endpoint_id(row["endpoint_id"]),
                    row["endpoint_revision"],
                    parse_definition(row["definition"]),
                )
            )
        deleted = []
        for row in payload["deleted_endpoints"]:
            if (
                not isinstance(row, dict)
                or set(row)
                != {"endpoint_id", "endpoint_revision", "display_name", "deleted_at"}
                or any(
                    type(row.get(key)) is not str or not row[key].strip()
                    for key in ("display_name", "deleted_at")
                )
            ):
                raise ModelSettingsError("settings_invalid")
            deleted.append(DeletedEndpoint(**row))
        receipts = []
        for row in payload["create_receipts"]:
            if not isinstance(row, dict) or set(row) != {
                "request_id",
                "definition_fingerprint",
                "endpoint_id",
            }:
                raise ModelSettingsError("settings_invalid")
            receipts.append(CreationReceipt(**row))
        return dict(
            custom_endpoints=tuple(active),
            deleted_endpoints=tuple(deleted),
            create_receipts=tuple(receipts),
        )
    except (InvalidEndpointDefinition, TypeError, KeyError) as exc:
        raise ModelSettingsError("settings_invalid") from exc


def _dump_price(override: UserPriceOverride | None) -> dict[str, str] | None:
    if override is None:
        return None
    body = {
        dimension: str(value)
        for dimension, _token in BILLING
        if (value := override.explicit(dimension)) is not None
    }
    return body or None


def _dump_ref(ref: ModelRef) -> dict[str, str]:
    return {"endpoint_id": ref.endpoint_id, "model_id": ref.model_id}


def _dump_pin(pin: PinRecord) -> dict[str, Any]:
    body: dict[str, Any] = {
        "endpoint_id": pin.endpoint_id,
        "model_id": pin.model_id,
    }
    if pin.wire_style_override is not None:
        body["wire_style_override"] = pin.wire_style_override
    if pin.display_name is not None:
        body["display_name"] = pin.display_name
    prices = _dump_price(pin.price_override)
    if prices is not None:
        body["price_override"] = prices
    return body


def _dump_snapshot(snapshot: ModelSettingsSnapshot) -> bytes:
    payload = {
        "schema_version": snapshot.schema_version,
        "revision": snapshot.revision,
        "pins": [_dump_pin(pin) for pin in snapshot.pins],
        "assignments": {
            "primary": _dump_ref(snapshot.assignments.primary),
            "retrieval_gate": (
                None
                if snapshot.assignments.retrieval_gate is None
                else _dump_ref(snapshot.assignments.retrieval_gate)
            ),
        },
        "custom_endpoints": [
            {
                "endpoint_id": row.endpoint_id,
                "endpoint_revision": row.endpoint_revision,
                "definition": row.definition.public(),
            }
            for row in snapshot.custom_endpoints
        ],
        "deleted_endpoints": [
            {
                "endpoint_id": row.endpoint_id,
                "endpoint_revision": row.endpoint_revision,
                "display_name": row.display_name,
                "deleted_at": row.deleted_at,
            }
            for row in snapshot.deleted_endpoints
        ],
        "create_receipts": [
            {
                "request_id": row.request_id,
                "definition_fingerprint": row.definition_fingerprint,
                "endpoint_id": row.endpoint_id,
            }
            for row in snapshot.create_receipts
        ],
    }
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode(
        "utf-8"
    )


def _assigned_keys(assignments: Assignments) -> set[tuple[str, str]]:
    keys = {_ref_key(assignments.primary)}
    if assignments.retrieval_gate is not None:
        keys.add(_ref_key(assignments.retrieval_gate))
    return keys


class ModelSettingsStore:
    """Load and mutate the settings file. Callers see snapshot + mutate only."""

    def __init__(self, path: Path, *, clock=None):
        del clock
        self._path = Path(path)
        self._lock = threading.RLock()
        self._snapshot: ModelSettingsSnapshot | None = None
        self._fingerprint = _Fingerprint(False, None)

    def load(self) -> ModelSettingsSnapshot:
        with self._lock:
            if (
                self._snapshot is not None
                and self._snapshot.status == "settings_write_uncertain"
            ):
                return self._snapshot
            return self._load_locked()

    def snapshot(self) -> ModelSettingsSnapshot:
        with self._lock:
            if self._snapshot is None:
                return self._load_locked()
            return self._snapshot

    def mutate(
        self,
        expected_revision: int,
        transform: Callable[[ModelSettingsSnapshot], ModelSettingsSnapshot],
    ) -> ModelSettingsSnapshot:
        with self._lock:
            current = (
                self._snapshot if self._snapshot is not None else self._load_locked()
            )
            if current.status != "ok":
                raise ModelSettingsError(
                    current.status,
                    save_state="unknown"
                    if current.status == "settings_write_uncertain"
                    else "not_saved",
                    application_state="unknown"
                    if current.status == "settings_write_uncertain"
                    else "not_applied",
                )
            if expected_revision != current.revision:
                raise ModelSettingsError("settings_conflict", "stale_revision")
            try:
                disk = self._read_fingerprint()
            except (ValueError, OSError) as exc:
                raise ModelSettingsError(
                    "settings_write_failed", "settings_unreadable"
                ) from exc
            if disk != self._fingerprint:
                raise ModelSettingsError("settings_conflict", "external_change")
            proposed = transform(current)
            removed = _pin_keys(current.pins) - _pin_keys(proposed.pins)
            if removed & _assigned_keys(current.assignments):
                raise ModelSettingsError("pin_assigned")
            _validate_snapshot(proposed)
            next_snapshot = replace(
                proposed,
                schema_version=CURRENT_SCHEMA_VERSION,
                revision=current.revision + 1,
                status="ok",
            )
            _validate_snapshot(next_snapshot)
            payload = _dump_snapshot(next_snapshot)
            if len(payload) > MAX_SETTINGS_BYTES:
                raise ModelSettingsError("settings_write_failed", "settings_too_large")
            # Publish only the old data until durability is confirmed, and
            # retain a conservative fence if a caller loses the writer's
            # return edge after replacement (including process control).
            self._snapshot = replace(current, status="settings_write_uncertain")
            try:
                self._fingerprint = self._write_atomic(payload, self._fingerprint)
                self._snapshot = next_snapshot
            except BaseException as exc:
                if getattr(exc, "save_state", None) == "not_saved" or isinstance(
                    exc, ModelSettingsError
                ):
                    self._snapshot = current
                else:
                    self._snapshot = replace(current, status="settings_write_uncertain")
                if not isinstance(exc, Exception) or isinstance(
                    exc, ModelSettingsError
                ):
                    raise
                unknown = self._snapshot.status == "settings_write_uncertain"
                raise ModelSettingsError(
                    "settings_write_failed",
                    save_state="unknown" if unknown else "not_saved",
                    application_state="unknown" if unknown else "not_applied",
                ) from exc
            return next_snapshot

    def _load_locked(self) -> ModelSettingsSnapshot:
        try:
            raw, fingerprint = self._read_bytes()
            self._fingerprint = fingerprint
            if raw is None:
                self._snapshot = _first_snapshot()
                return self._snapshot
            payload = json.loads(raw.decode("utf-8"))
            if not isinstance(payload, dict):
                raise ModelSettingsError("settings_invalid")
            snapshot = _parse_payload(payload)
        except ModelSettingsError as exc:
            status: SettingsStatus = (
                "settings_schema_newer"
                if exc.code == "settings_schema_newer"
                else "settings_invalid"
            )
            snapshot = replace(_first_snapshot(), status=status)
        except UnicodeDecodeError, json.JSONDecodeError, ValueError, OSError, TypeError:
            snapshot = replace(_first_snapshot(), status="settings_invalid")
        self._snapshot = snapshot
        return snapshot

    def creation_receipt(
        self,
        request_id: str,
        *,
        for_mutation: bool = False,
    ) -> CreationReceipt | None:
        """A receipt must be based on a readable, still-owned durable snapshot."""
        with self._lock:
            current = self.snapshot()
            try:
                if current.status != "ok":
                    raise ModelSettingsError("create_receipt_unavailable")
                if self._read_fingerprint() != self._fingerprint:
                    raise ModelSettingsError(
                        "settings_conflict"
                        if for_mutation
                        else "create_receipt_unavailable",
                        "external_change",
                    )
            except (OSError, ValueError) as exc:
                raise ModelSettingsError(
                    "settings_write_failed"
                    if for_mutation
                    else "create_receipt_unavailable",
                    "settings_unreadable",
                ) from exc
            return current.receipt(request_id)

    def checked_snapshot(self) -> ModelSettingsSnapshot:
        """A target read must never turn an unowned/stale file into not_found."""
        with self._lock:
            current = self.snapshot()
            try:
                if current.status != "ok":
                    raise ModelSettingsError("endpoint_identity_unavailable")
                if self._read_fingerprint() != self._fingerprint:
                    raise ModelSettingsError(
                        "endpoint_identity_unavailable", "external_change"
                    )
            except (OSError, ValueError) as exc:
                raise ModelSettingsError(
                    "endpoint_identity_unavailable", "settings_unreadable"
                ) from exc
            return current

    def _read_bytes(self) -> tuple[bytes | None, _Fingerprint]:
        from agent_alfred.atomic_config import read_bytes

        raw, digest = read_bytes(self._path)
        return raw, _Fingerprint(raw is not None, digest)

    def _read_fingerprint(self) -> _Fingerprint:
        _, fingerprint = self._read_bytes()
        return fingerprint

    def _write_atomic(self, data: bytes, expected: _Fingerprint) -> _Fingerprint:
        from agent_alfred.atomic_config import DiskConflict, write_atomic

        try:
            digest = write_atomic(self._path, data, expected.digest)
        except DiskConflict as error:
            raise ModelSettingsError("settings_conflict", "external_change") from error
        return _Fingerprint(True, digest)
