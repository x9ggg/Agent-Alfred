"""Read-only Run evidence. Missing process facts never change a Run outcome."""

from __future__ import annotations

import hashlib
import json
import os
import stat
from dataclasses import asdict
from datetime import datetime
from pathlib import Path
from typing import Any

from agent_alfred.pricing import project_cost

MAX_TRACE_BYTES = 32 * 1024 * 1024


def read_evidence(
    store,
    redactor,
    run_id: str,
    trace_root: Path,
    *,
    overrides=None,
    prices=None,
    computed_at: str | None = None,
    accounting_attempts: list | None = None,
) -> dict | None:
    with store.reading() as conn:
        row = conn.execute(
            "SELECT phase, telemetry, endpoint_bindings FROM runs WHERE run_id = ?",
            (run_id,),
        ).fetchone()
        if row is None:
            return None
        pruned = conn.execute(
            "SELECT prune_reason FROM trace_prunes WHERE run_id = ?", (run_id,)
        ).fetchone()
        input_rows = conn.execute(
            "SELECT kind,explanation FROM run_input_explanations WHERE run_id=? "
            "ORDER BY id",
            (run_id,),
        ).fetchall()
    from agent_alfred.runtime.telemetry import finalization_metadata

    metadata = finalization_metadata(row[1], phase=row[0])
    try:
        telemetry = json.loads(row[1]) if row[1] else {}
        if not isinstance(telemetry, dict):
            telemetry = {}
    except ValueError, TypeError:
        telemetry = {}
    if not isinstance(telemetry.get("memory"), dict):
        telemetry["memory"] = {
            "gate_state": "legacy_unknown",
            "gate": None,
            "input_attempts": [],
        }
    if not isinstance(telemetry.get("attempts"), list):
        telemetry["attempts"] = []
    if input_rows:
        memory = telemetry.setdefault("memory", {
            "gate_state": "legacy_unknown", "gate": None,
        })
        memory["input_attempts"] = []
        memory["input_unconfirmed"] = []
        for kind, encoded in input_rows:
            explanation = json.loads(encoded)
            if kind == "attempt":
                state = explanation.get("dispatch_state")
                if state == "unconfirmed":
                    memory["input_unconfirmed"].append({
                        key: explanation[key]
                        for key in ("attempt_id", "purpose", "step_index")
                    })
                elif state != "not_sent":
                    memory["input_attempts"].append(explanation)
            else:
                key = "input_failure" if kind == "failure" else "input_preparation"
                memory[key] = explanation
    # Active and pending Runs are presented by the existing SSE ReplayRing.
    # Disk evidence is historical once the durable index says finished,
    # including interrupted recovery without a telemetry record.
    status, events = (
        _read_trace(trace_root, run_id) if row[0] == "finished"
        else ("live", [])
    )
    if pruned:
        status, events = "pruned", []
    try:
        safe_events = [_safe_event(event) for event in events]
    except (ValueError, KeyError, TypeError, AttributeError):
        status, safe_events = "unavailable", []
    if "input_preparation" in telemetry.get("memory", {}):
        # A start event is preparation, not proof of transport dispatch. Keep
        # identities proved independently by model accounting, confirmed input
        # registration, or a durable terminal snapshot. Missing receipts cannot
        # erase real process facts, nor may preparation manufacture a call.
        actual = {
            entry["attempt_id"]
            for entry in telemetry["memory"].get("input_attempts", [])
        }
        actual.update(
            entry["attempt_id"] for entry in telemetry.get("attempts", [])
        )
        actual.update(
            event["envelope"].get("attempt_id") for event in safe_events
            if event["payload"]["name"] in ("attempt.committed", "attempt.aborted")
        )
        safe_events = [
            event for event in safe_events
            if event["envelope"].get("attempt_id") is None
            or event["envelope"]["attempt_id"] in actual
        ]
    models = _attempt_models(safe_events)
    bindings, bindings_status = _endpoint_bindings(row[2])
    try:
        projected = redactor.redact_jsonable(
            {
                "run_id": run_id,
                "trace_status": status,
                "trace_incomplete": telemetry.get("trace_incomplete"),
                "recording_state": metadata["recording_state"],
                "endpoint_bindings": bindings,
                "endpoint_bindings_status": bindings_status,
                "events": safe_events,
                "memory": telemetry.get("memory", {
                    "gate_state": "legacy_unknown", "gate": None, "input_attempts": []
                }),
                "support_overrides": [
                    asdict(item) for item in overrides.for_run(run_id)
                ]
                if overrides
                else [],
                "attempts": accounting_attempts
                if accounting_attempts is not None else [
                    _attempt_evidence(
                        attempt, models, prices, computed_at
                    )
                    for attempt in telemetry.get("attempts", [])
                ],
            }
        )
    except Exception:
        return {
            "run_id": run_id,
            "trace_status": "unavailable",
            "trace_incomplete": None,
            "recording_state": None,
            "endpoint_bindings": None,
            "endpoint_bindings_status": "unavailable",
            "events": [],
            "attempts": [],
            "support_overrides": [],
        }
    return projected


def _endpoint_bindings(raw):
    if raw is None:
        return None, "unknown"
    try:
        value = json.loads(raw)
        if (
            not isinstance(value, dict)
            or type(value.get("schema_version")) is not int
            or value["schema_version"] != 1
        ):
            return None, "unavailable"
        fields = {
            "role", "model_id", "wire_style", "origin", "endpoint_id",
            "display_name", "endpoint_revision", "base_url", "base_url_source",
            "authentication_mode", "effective_generation",
        }
        projected = {"schema_version": 1}
        for role in ("primary", "retrieval_gate"):
            binding = value.get(role)
            if binding is None:
                projected[role] = None
                continue
            if (
                not isinstance(binding, dict)
                or binding.get("role") != role
                or not fields.issubset(binding)
                or binding.get("origin") not in ("builtin", "custom")
                or type(binding.get("endpoint_revision")) is not int
                or binding["endpoint_revision"] < 0
                or binding.get("authentication_mode") not in ("environment", "none")
                or not isinstance(binding.get("base_url_source"), dict)
                or binding["base_url_source"].get("mode")
                not in ("literal", "environment")
                or any(type(binding.get(name)) is not str or not binding[name]
                       for name in (
                           "model_id", "wire_style", "endpoint_id",
                           "display_name", "effective_generation",
                       ))
                or binding.get("base_url") is not None
                and type(binding["base_url"]) is not str
            ):
                return None, "unavailable"
            projected[role] = {name: binding[name] for name in fields}
        if all(projected[role] is None for role in ("primary", "retrieval_gate")):
            return None, "unknown"
        return projected, "available"
    except (ValueError, TypeError):
        return None, "unavailable"


def _read_regular_at(dir_fd: int, name: str, limit: int) -> bytes:
    flags = (
        os.O_RDONLY
        | getattr(os, "O_NOFOLLOW", 0)
        | getattr(os, "O_NONBLOCK", 0)
    )
    fd = os.open(name, flags, dir_fd=dir_fd)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise OSError("not a regular file")
        chunks: list[bytes] = []
        remaining = limit
        while remaining > 0:
            chunk = os.read(fd, min(65536, remaining))
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
        return b"".join(chunks)
    finally:
        os.close(fd)


def _open_dir_nofollow(path: Path | str, *, dir_fd: int | None = None) -> int:
    flags = (
        os.O_RDONLY
        | getattr(os, "O_DIRECTORY", 0)
        | getattr(os, "O_NOFOLLOW", 0)
        | getattr(os, "O_NONBLOCK", 0)
    )
    fd = os.open(path, flags, dir_fd=dir_fd)
    try:
        info = os.fstat(fd)
        if not stat.S_ISDIR(info.st_mode):
            raise OSError("not a directory")
    except BaseException:
        os.close(fd)
        raise
    return fd


def _read_trace(root: Path, run_id: str, *, detailed=False) -> tuple[str, list]:
    digest = hashlib.sha256(run_id.encode()).hexdigest()[:32]
    try:
        candidates = list(root.glob(f"????-??-??/??????Z-{digest}"))
        if len(candidates) != 1:
            reason = "missing" if not candidates else "corrupt"
            return reason if detailed else "unavailable", []
        bundle = candidates[0]
        root_fd = _open_dir_nofollow(root)
        try:
            day_fd = _open_dir_nofollow(bundle.parent.name, dir_fd=root_fd)
            try:
                bundle_fd = _open_dir_nofollow(bundle.name, dir_fd=day_fd)
                try:
                    metadata = json.loads(
                        _read_regular_at(bundle_fd, "meta.json", 8193)
                    )
                    created = datetime.fromisoformat(
                        metadata["created_at"].replace("Z", "+00:00")
                    )
                    if (
                        metadata["run_id"] != run_id
                        or metadata["run_storage_id"] != digest
                        or metadata["run_dir_name"] != bundle.name
                        or created.strftime("%Y-%m-%d") != bundle.parent.name
                        or created.strftime("%H%M%S") + "Z-" + digest != bundle.name
                    ):
                        return "corrupt" if detailed else "unavailable", []
                    data = _read_regular_at(
                        bundle_fd, "trace.jsonl", MAX_TRACE_BYTES + 1
                    )
                finally:
                    os.close(bundle_fd)
            finally:
                os.close(day_fd)
        finally:
            os.close(root_fd)
        if len(data) > MAX_TRACE_BYTES:
            return "too_large", []
        lines = data.splitlines(keepends=True)
        complete = bool(lines) and lines[-1].endswith(b"\n")
        if not complete and lines:
            lines.pop()
        events = [json.loads(line) for line in lines]
        previous = 0
        for event in events:
            if (
                event["run_id"] != run_id
                or event["process_instance_id"] != metadata["process_instance_id"]
                or type(event["seq"]) is not int
                or event["seq"] <= previous
            ):
                return "corrupt" if detailed else "unavailable", []
            previous = event["seq"]
        finished = events and events[-1]["payload_name"] == "run.finished"
        return ("available" if complete and finished else "partial"), events
    except FileNotFoundError:
        return "missing" if detailed else "unavailable", []
    except (OSError, ValueError, KeyError, TypeError):
        return "corrupt" if detailed else "unavailable", []


def _safe_event(event: dict) -> dict:
    payload = event["payload"]
    selected = {
        key: payload[key]
        for key in (
            "name",
            "attempt_id",
            "model",
            "streamed",
            "duration_ms",
            "stop_reason",
            "outcome",
        )
        if key in payload
    }
    if payload.get("name", "").startswith(("graph.", "node.")):
        selected.update({key: payload[key] for key in (
            "graph_id", "topology_hash", "schema_version", "result", "reason",
            "route_label",
        ) if key in payload})
    if payload.get("code") == "model_support_flipped":
        selected.update(
            {
                key: payload[key]
                for key in ("code", "detail", "evidence")
                if key in payload
            }
        )
    selected["blocks"] = [
        {"type": "text", "text": block["text"]} if block.get("type") == "text"
        else {"type": block.get("type", "unknown")}
        for block in payload.get("blocks", [])
    ]
    if payload.get("name") == "step.started":
        selected["skill_system"] = [
            block["text"]
            for block in payload.get("system") or ()
            if block.get("type") == "text"
            and isinstance(block.get("text"), str)
            and block["text"].startswith("<skills>\n")
        ]
    error = payload.get("error")
    if isinstance(error, dict):
        selected["error"] = {"code": error.get("code")}
    elif isinstance(error, str):
        selected["error"] = error
    return {"seq": event["seq"], "process_instance_id": event["process_instance_id"],
            "envelope": {key: event.get(key) for key in (
                "run_id", "session_id", "step_index", "attempt_id", "ts", "source"
            )} | ({"node_id": event["node_id"]}
                  if event.get("node_id") is not None else {}), "payload": selected}


def _attempt_evidence(attempt, models, prices, computed_at) -> dict[str, Any]:
    model = attempt.get("model")
    if isinstance(model, dict):
        endpoint_id, model_id = model.get("endpoint_id"), model.get("model_id")
    else:
        endpoint_id, model_id = models.get(attempt["attempt_id"], (None, None))
    return {
        "attempt_id": attempt["attempt_id"],
        "outcome": attempt["outcome"],
        "usage": _safe_usage(attempt.get("usage")),
        "cost": cost(
            attempt.get("usage"),
            prices,
            endpoint_id=endpoint_id,
            model_id=model_id,
            computed_at=computed_at,
        ),
    }


def _attempt_models(events: list) -> dict[str, tuple[str | None, str | None]]:
    found: dict[str, tuple[str | None, str | None]] = {}
    for event in events:
        payload = event.get("payload") or {}
        attempt_id = payload.get("attempt_id")
        model = payload.get("model")
        if not attempt_id or not isinstance(model, dict):
            continue
        found[attempt_id] = (model.get("endpoint_id"), model.get("model_id"))
    return found


def _safe_usage(usage: dict | None) -> dict:
    return {key: value for key, value in (usage or {}).items()
            if key in {"total_input_tokens", "uncached_input_tokens",
                       "cache_read_tokens", "cache_write_tokens", "output_tokens",
                       "reasoning_tokens", "endpoint_reported_cost_usd"}}


def cost(
    usage: dict | None,
    prices=None,
    *,
    endpoint_id: str | None = None,
    model_id: str | None = None,
    computed_at: str | None = None,
) -> dict[str, Any]:
    """Project a ledger amount at render time. Telemetry stays token facts."""
    return project_cost(
        usage,
        prices,
        endpoint_id=endpoint_id,
        model_id=model_id,
        computed_at=computed_at,
    )
