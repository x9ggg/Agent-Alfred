"""Immutable body-free accounting views; explicit expiry, never partial membership."""

from __future__ import annotations

import hashlib
import json
import threading
import uuid
from collections.abc import Callable, Container, Iterable, Mapping, Sequence
from contextlib import closing
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from agent_alfred.clock import Clock, format_instant
from agent_alfred.pricing import (
    BILLING,
    PriceBook,
    PriceQuote,
    decimal_add,
    project_cost,
    valid_reported_decimal,
)
from agent_alfred.pricing import (
    MAX_REPORTED_DIGITS as MAX_REPORTED_DIGITS,
)
from agent_alfred.runtime.telemetry import finalization_metadata

TOKENS = (
    "total_input_tokens",
    "uncached_input_tokens",
    "cache_read_tokens",
    "cache_write_tokens",
    "output_tokens",
    "reasoning_tokens",
)
_valid_reported_decimal = valid_reported_decimal


CancelCheck = Callable[[], object] | None


class AccountingError(ValueError):
    pass


def normalize_filters(value: Any, now: datetime) -> dict[str, Any]:
    if not isinstance(value, dict) or set(value) - {
        "range",
        "timezone",
        "start",
        "end",
        "session_id",
        "purpose",
        "tool",
        "run_id",
    }:
        raise AccountingError("invalid_filters")
    try:
        zone = ZoneInfo(value.get("timezone", ""))
    except ZoneInfoNotFoundError, ValueError, TypeError:
        raise AccountingError("invalid_timezone") from None
    kind = value.get("range", "7d")
    today = now.astimezone(zone).date()
    if kind == "all":
        start = end = None
    elif kind in ("today", "7d", "30d"):
        start = today - timedelta(days={"today": 0, "7d": 6, "30d": 29}[kind])
        end = today + timedelta(days=1)
    elif kind == "custom":
        try:
            start, end = (
                date.fromisoformat(value["start"]),
                date.fromisoformat(value["end"]),
            )
        except KeyError, ValueError, TypeError:
            raise AccountingError("invalid_interval") from None
        if start >= end:
            raise AccountingError("invalid_interval")
    else:
        raise AccountingError("invalid_range")
    result: dict[str, Any] = {
        k: value[k] for k in ("session_id", "purpose", "tool", "run_id") if value.get(k)
    }
    if any(type(v) is not str for v in result.values()):
        raise AccountingError("invalid_filters")
    result.update(
        range=kind,
        timezone=zone.key,
        start=None
        if start is None
        else datetime.combine(start, time(), zone).astimezone(UTC).isoformat(),
        end=None
        if end is None
        else datetime.combine(end, time(), zone).astimezone(UTC).isoformat(),
    )
    return result


class FrozenPrices:
    def __init__(
        self,
        prices: PriceBook,
        identities: Iterable[tuple[str, str]],
        *,
        cancelled: CancelCheck = None,
    ) -> None:
        self.values: dict[tuple[str, str, str], PriceQuote | None] = {}
        for endpoint, model in sorted(identities):
            for dimension, _ in BILLING:
                _check_cancel(cancelled)
                self.values[(endpoint, model, dimension)] = prices.quote(
                    endpoint, model, dimension
                )

    def quote(
        self, endpoint_id: str, model_id: str, dimension: str
    ) -> PriceQuote | None:
        return self.values.get((endpoint_id, model_id, dimension))


def safe_attempt(
    raw: Any, prices: PriceBook, at: str | None
) -> dict[str, Any]:
    if not isinstance(raw, dict) or not isinstance(raw.get("attempt_id"), str):
        raise ValueError("invalid_attempt")
    usage = raw.get("usage")
    if not isinstance(usage, dict):
        usage = {}
    safe: dict[str, Any] = {}
    for key in TOKENS:
        value = usage.get(key)
        safe[key] = value if type(value) is int and value >= 0 else None
    reported_cost = usage.get("endpoint_reported_cost_usd")
    if type(reported_cost) is str or type(reported_cost) is int:
        try:
            amount = Decimal(reported_cost)
            if _valid_reported_decimal(amount):
                safe["endpoint_reported_cost_usd"] = format(amount, "f")
        except InvalidOperation:
            pass
    raw_model = raw.get("model")
    endpoint_id: str | None
    model_id: str | None
    if (
        isinstance(raw_model, dict)
        and type(raw_model.get("endpoint_id")) is str
        and type(raw_model.get("model_id")) is str
    ):
        endpoint_id = raw_model["endpoint_id"]
        model_id = raw_model["model_id"]
    else:
        endpoint_id = None
        model_id = None
    model_info: dict[str, str | None] = {
        "endpoint_id": endpoint_id,
        "model_id": model_id,
    }
    return {
        "attempt_id": raw["attempt_id"],
        "outcome": raw.get("outcome")
        if raw.get("outcome") in ("committed", "aborted")
        else "unrecorded",
        "model": dict(model_info),
        "usage": safe,
        "cost": project_cost(
            safe,
            prices,
            endpoint_id=endpoint_id,
            model_id=model_id,
            computed_at=at,
        ),
    }


_decimal_add = decimal_add


def _check_cancel(cancelled: CancelCheck) -> None:
    if cancelled is not None and cancelled():
        raise AccountingError("read_cancelled")


def summary(
    rows: Sequence[Mapping[str, Any]], *, cancelled: CancelCheck = None
) -> dict[str, Any]:
    price_sources: dict[str, int] = {}
    tokens: dict[str, dict[str, int]] = {
        k: {"known": 0, "missing_attempts": 0} for k in TOKENS
    }
    tool_cost_states: dict[str, int] = {
        k: 0 for k in ("not_billable", "reported", "unknown", "unrecorded")
    }
    result: dict[str, Any] = {
        "run_count": len(rows),
        "attempt_count": 0,
        "unknown_cost_attempts": 0,
        "exact_attempts": 0,
        "estimated_attempts": 0,
        "price_sources": price_sources,
        "stale_price_attempts": 0,
        "tiered_price_attempts": 0,
        "incomplete_runs": 0,
        "tool_requests": 0,
        "confirmed_starts": 0,
        "not_started": 0,
        "unconfirmed_starts": 0,
        "tokens": tokens,
        "tool_cost_states": tool_cost_states,
    }
    exact = estimated = Decimal(0)
    groups: dict[tuple[str, str], Decimal] = {}
    for row in rows:
        _check_cancel(cancelled)
        result["incomplete_runs"] += bool(row["coverage"])
        for attempt in row["attempts"]:
            _check_cancel(cancelled)
            result["attempt_count"] += 1
            cost = attempt["cost"]
            if cost["state"] == "exact":
                result["exact_attempts"] += 1
                exact = _decimal_add(exact, Decimal(cost["amount"]))
            elif cost["state"] == "estimated":
                result["estimated_attempts"] += 1
                components = cost["price_components"]
                for source in {item["source"] for item in components}:
                    price_sources[source] = price_sources.get(source, 0) + 1
                result["stale_price_attempts"] += any(c["stale"] for c in components)
                result["tiered_price_attempts"] += any(c["tiered"] for c in components)
                estimated = _decimal_add(estimated, Decimal(cost["amount"]))
            else:
                result["unknown_cost_attempts"] += 1
            for key in TOKENS:
                value = attempt["usage"][key]
                tokens[key][
                    "missing_attempts" if value is None else "known"
                ] += 1 if value is None else value
        for tool in row["tools"]:
            _check_cancel(cancelled)
            result["tool_requests"] += 1
            result[
                {
                    "confirmed": "confirmed_starts",
                    "not_started": "not_started",
                    "unconfirmed": "unconfirmed_starts",
                }.get(tool["start_confirmation"], "unconfirmed_starts")
            ] += 1
            cost = tool.get("cost")
            if cost is None:
                kind = "unrecorded"
            elif isinstance(cost, Mapping):
                raw_kind = cost.get("kind", "unrecorded")
                kind = raw_kind if type(raw_kind) is str else "unknown"
            else:
                kind = "unknown"
            if kind == "reported":
                try:
                    raw_units = cost["units"]
                    if isinstance(raw_units, bool) or not isinstance(
                        raw_units, (str, int, Decimal)
                    ):
                        raise ValueError("invalid_cost")
                    amount = Decimal(raw_units)
                    service = cost.get("service")
                    unit = cost.get("unit")
                    if (
                        not _valid_reported_decimal(amount)
                        or type(service) is not str
                        or not service
                        or type(unit) is not str
                        or not unit
                    ):
                        raise ValueError("invalid_cost")
                    group_key = (service, unit)
                    previous = groups.get(group_key, Decimal(0))
                    # Service reports can carry more fractional places than the
                    # default Decimal context; totals must not silently round.
                    groups[group_key] = _decimal_add(previous, amount)
                except ValueError, TypeError, KeyError, InvalidOperation:
                    kind = "unknown"
            tool_cost_states[
                kind if kind in tool_cost_states else "unknown"
            ] += 1
    result.update(
        exact_usd=format(exact, "f"),
        estimated_usd=format(estimated, "f"),
        tool_costs=[
            {"service": k[0], "unit": k[1], "units": format(v, "f")}
            for k, v in sorted(groups.items())
        ],
    )
    return result


class AccountingSnapshots:
    def __init__(
        self,
        store: Any,
        metering: Any,
        clock: Clock,
        process_id: str,
        price_factory: Callable[[], PriceBook],
        *,
        ttl: float = 900,
        max_count: int = 8,
        max_bytes: int = 64 * 1024 * 1024,
    ) -> None:
        self.store, self.metering, self.clock = store, metering, clock
        self.process_id, self.price_factory = process_id, price_factory
        self.ttl, self.max_count, self.max_bytes = ttl, max_count, max_bytes
        self.lock = threading.RLock()
        self.snapshots: dict[str, tuple[float, bytes]] = {}

    def create(
        self, filters: Any, *, recording_failed: Container[str] = ()
    ) -> dict[str, Any]:
        with self.lock:
            now = self.clock.wall_utc()
            normalized = normalize_filters(filters, now)
            self._expire()
            if len(self.snapshots) >= self.max_count:
                raise AccountingError("snapshot_quota")
            result = self._build(normalized, now, recording_failed=recording_failed)
            for row in result["runs"]:
                row.pop("_model_coverage", None)
            encoded = json.dumps(result, ensure_ascii=False).encode()
            if (
                len(encoded) + sum(len(v[1]) for v in self.snapshots.values())
                > self.max_bytes
            ):
                raise AccountingError("snapshot_quota")
            self.snapshots[result["snapshot_id"]] = (
                self.clock.monotonic() + self.ttl,
                encoded,
            )
            return self.page(result["snapshot_id"])

    def _build(
        self,
        normalized: Mapping[str, Any],
        now: datetime,
        *,
        recording_failed: Container[str] = (),
        cancelled: CancelCheck = None,
    ) -> dict[str, Any]:
        """The one member/price projection for retained and request-local reads."""
        _check_cancel(cancelled)
        prices = self.price_factory()
        rows: list[dict[str, Any]] = []
        unresolved_membership: list[str] = []
        captured_bytes = 0
        # No read transaction survives this block. A single consistent read
        # fixes membership, metering, telemetry, and prune facts together.
        with self.store.transaction() as conn:
            conn.execute("BEGIN")
            cursor = conn.execute("""SELECT run_id,session_id,purpose,phase,outcome,
                accepted_at,started_at,activity_revision,telemetry FROM runs
                ORDER BY activity_revision DESC,run_id DESC""")
            with closing(cursor):
                names = [d[0] for d in cursor.description]
                for values in cursor:
                    _check_cancel(cancelled)
                    row = dict(zip(names, values, strict=True))
                    if any(
                        normalized.get(k) and normalized[k] != row[k]
                        for k in ("run_id", "session_id", "purpose")
                    ):
                        continue
                    tools = self.metering.read(row["run_id"], conn=conn)
                    for tool in tools:
                        identity = json.dumps(
                            [tool["source_id"], tool["capability_id"]],
                            separators=(",", ":"),
                        )
                        tool["identity"] = identity
                        tool["matches_filter"] = identity == normalized.get("tool")
                    if normalized.get("tool") and not any(
                        t["matches_filter"] for t in tools
                    ):
                        continue
                    row["at"] = row["started_at"] or row["accepted_at"]
                    row["time_basis"] = (
                        "started_at" if row["started_at"] else "accepted_at"
                    )
                    coverage = []
                    try:
                        instant = datetime.fromisoformat(row["at"])
                        if instant.tzinfo is None:
                            raise ValueError("naive_time")
                    except ValueError, TypeError:
                        instant = None
                        row["at"], row["time_basis"] = None, "unrecorded"
                        coverage.append("time_unrecorded")
                        if normalized["start"]:
                            unresolved_membership.append(row["run_id"])
                            captured_bytes += len(row["run_id"].encode()) + 64
                            if captured_bytes > self.max_bytes:
                                raise AccountingError("snapshot_quota")
                            continue
                    if (
                        normalized["start"]
                        and instant is not None
                        and not (
                            datetime.fromisoformat(normalized["start"])
                            <= instant
                            < datetime.fromisoformat(normalized["end"])
                        )
                    ):
                        continue
                    raw = row.pop("telemetry")
                    captured_bytes += len(raw.encode()) if isinstance(raw, str) else 0
                    captured_bytes += len(json.dumps(tools).encode()) + 512
                    if captured_bytes > self.max_bytes:
                        raise AccountingError("snapshot_quota")
                    try:
                        telemetry = json.loads(raw) if raw else {}
                        attempts = telemetry.get("attempts")
                        if not isinstance(attempts, list):
                            raise ValueError("missing_attempts")
                    except ValueError, TypeError, AttributeError:
                        telemetry, attempts = {}, []
                        coverage.append("telemetry_unreadable_or_missing")
                    if (
                        telemetry.get("accounting_version") != 1
                        or row["outcome"] in ("failed", "interrupted")
                    ) and not attempts:
                        coverage.append("attempt_count_unconfirmed")
                    if row["phase"] != "finished":
                        coverage.append(
                            "recording_pending"
                            if row["run_id"] not in recording_failed
                            else "recording_failed"
                        )
                    if (
                        row["run_id"] in recording_failed
                        and "recording_failed" not in coverage
                    ):
                        coverage.append("recording_failed")
                    if telemetry.get("accounting_version") != 1:
                        coverage.append("historic_tool_metering_unrecorded")
                    pruned = conn.execute(
                        "SELECT prune_reason FROM trace_prunes WHERE run_id=?",
                        (row["run_id"],),
                    ).fetchone()
                    model_coverage = set(coverage) - {
                        "historic_tool_metering_unrecorded",
                        "time_unrecorded",
                    }
                    if (
                        row["phase"] == "finished"
                        and finalization_metadata(raw, phase=row["phase"])[
                            "recording_state"
                        ]
                        is None
                    ):
                        model_coverage.add("telemetry_unreadable_or_missing")
                    memory = telemetry.get("memory")
                    if isinstance(memory, dict) and memory.get("input_unconfirmed"):
                        model_coverage.add("attempt_count_unconfirmed")
                    row.update(
                        _model_coverage=sorted(model_coverage),
                        tools=tools,
                        coverage=coverage,
                        raw_attempts=attempts,
                        trace_incomplete=telemetry.get("trace_incomplete")
                        if type(telemetry.get("trace_incomplete")) is bool
                        else None,
                        prune_reason=pruned[0] if pruned else None,
                    )
                    rows.append(row)
        identities: set[tuple[str, str]] = set()
        for row in rows:
            _check_cancel(cancelled)
            for raw in row["raw_attempts"]:
                _check_cancel(cancelled)
                model = raw.get("model") if isinstance(raw, dict) else None
                if isinstance(model, dict) and all(
                    type(model.get(k)) is str for k in ("endpoint_id", "model_id")
                ):
                    identities.add((model["endpoint_id"], model["model_id"]))
        frozen = FrozenPrices(prices, identities, cancelled=cancelled)
        at = format_instant(now)
        for row in rows:
            _check_cancel(cancelled)
            row["attempts"] = []
            seen: set[str] = set()
            for raw in row.pop("raw_attempts"):
                _check_cancel(cancelled)
                try:
                    attempt = safe_attempt(raw, frozen, at)
                    if attempt["attempt_id"] in seen:
                        raise ValueError("duplicate_attempt")
                    seen.add(attempt["attempt_id"])
                    row["attempts"].append(attempt)
                except ValueError, TypeError, KeyError:
                    row["coverage"].append("damaged_attempt")
                    row["_model_coverage"].append("damaged_attempt")
        result = {
            "snapshot_id": uuid.uuid4().hex,
            "process_instance_id": self.process_id,
            "computed_at": at,
            "filters": normalized,
            "expires_at": format_instant(now + timedelta(seconds=self.ttl)),
            "summary": summary(rows, cancelled=cancelled),
            "unresolved_membership": unresolved_membership,
            "runs": rows,
            "history_boundary": "Persistent Runs only; legacy messages excluded.",
        }
        result["price_version"] = hashlib.sha256(
            repr(frozen.values).encode()
        ).hexdigest()
        _check_cancel(cancelled)
        if len(json.dumps(result, ensure_ascii=False).encode()) > self.max_bytes:
            raise AccountingError("snapshot_quota")
        return result

    def period(
        self,
        filters: Any,
        *,
        recording_failed: Container[str] = (),
        cancelled: CancelCheck = None,
    ) -> dict[str, Any]:
        if not isinstance(filters, dict) or set(filters) - {"range", "timezone"}:
            raise AccountingError("invalid_input")
        if filters.get("range") not in ("today", "7d", "30d"):
            raise AccountingError("invalid_range")
        # Same concurrency boundary; do not expire, renew or touch Ops slots.
        with self.lock:
            now = self.clock.wall_utc()
            normalized = normalize_filters(filters, now)
            value = self._build(
                normalized, now, recording_failed=recording_failed, cancelled=cancelled
            )
            rows = value.pop("runs")
            reasons: dict[str, int] = {}
            model_reasons: dict[str, int] = {}
            model_incomplete = 0
            for row in rows:
                _check_cancel(cancelled)
                model = set(row["_model_coverage"])
                model_incomplete += bool(model)
                for reason in set(row["coverage"]):
                    reasons[reason] = reasons.get(reason, 0) + 1
                for reason in model:
                    model_reasons[reason] = model_reasons.get(reason, 0) + 1
            zone = ZoneInfo(normalized["timezone"])
            value.update(
                observation_id=value.pop("snapshot_id"),
                expires_at=format_instant(now + timedelta(seconds=min(self.ttl, 900))),
                unresolved_membership_count=len(value.pop("unresolved_membership")),
                ops_filters={
                    "range": "custom",
                    "timezone": zone.key,
                    **{
                        name: datetime.fromisoformat(normalized[name])
                        .astimezone(zone)
                        .date()
                        .isoformat()
                        for name in ("start", "end")
                    },
                },
                coverage={
                    "incomplete_runs": value["summary"]["incomplete_runs"],
                    "reasons": reasons,
                },
                model_coverage={
                    "complete": model_incomplete == 0,
                    "incomplete_runs": model_incomplete,
                    "reasons": model_reasons,
                },
            )
            return value

    def _expire(self) -> None:
        now = self.clock.monotonic()
        for key in list(self.snapshots):
            if self.snapshots[key][0] <= now:
                del self.snapshots[key]

    def get(self, identity: str) -> dict[str, Any]:
        with self.lock:
            self._expire()
            if identity not in self.snapshots:
                raise AccountingError("snapshot_expired")
            loaded: dict[str, Any] = json.loads(self.snapshots[identity][1])
            return loaded

    def page(self, identity: str, offset: int = 0) -> dict[str, Any]:
        if type(offset) is not int or offset < 0:
            raise AccountingError("invalid_cursor")
        value = self.get(identity)
        rows = value.pop("runs")
        value["runs"] = [
            {k: v for k, v in row.items() if k not in ("attempts", "tools")}
            for row in rows[offset : offset + 50]
        ]
        value["next_offset"] = offset + 50 if offset + 50 < len(rows) else None
        return value

    def detail(self, identity: str, run_id: str) -> dict[str, Any]:
        value = self.get(identity)
        row = next((r for r in value.pop("runs") if r["run_id"] == run_id), None)
        if row is None:
            raise AccountingError("run_not_in_snapshot")
        return {**value, "run": row}
