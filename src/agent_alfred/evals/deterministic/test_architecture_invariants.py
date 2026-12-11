"""Deterministic tests for scripts/check_architecture.py and domain invariants."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[4]
_SCRIPTS = _REPO / "scripts"


def _load_checker():
    path = _SCRIPTS / "check_architecture.py"
    spec = importlib.util.spec_from_file_location("_script_check_architecture", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    old_path = list(sys.path)
    sys.path.insert(0, str(_SCRIPTS))
    try:
        spec.loader.exec_module(module)
    finally:
        sys.path[:] = old_path
    return module


def _scaffold_tree(tmp_path: Path) -> Path:
    pkg = tmp_path / "src" / "agent_alfred"
    (pkg / "loop").mkdir(parents=True)
    (pkg / "memory" / "semantic").mkdir(parents=True)
    (pkg / "runtime").mkdir(parents=True)
    (pkg / "_schema").mkdir(parents=True)
    (pkg / "ops" / "static").mkdir(parents=True)
    (pkg / "py.typed").write_text("", encoding="utf-8")
    (pkg / "__init__.py").write_text("", encoding="utf-8")
    return pkg


def test_repository_passes_all_architecture_invariants(capsys) -> None:
    checker = _load_checker()
    assert checker.validate_repo(_REPO) == []
    assert checker.main() == 0
    assert capsys.readouterr().out == "PASS: architecture check\n"


@pytest.mark.parametrize(
    ("rel_path", "source", "expected_fragment"),
    [
        (
            "core.py",
            "async def bad_coro():\n    return 1\n",
            "async syntax AsyncFunctionDef is forbidden",
        ),
        (
            "core.py",
            "import asyncio\n",
            "importing asyncio is forbidden",
        ),
        (
            "loop/assistant.py",
            "from agent_alfred.retry import RetryClient\n",
            "loop module imports forbidden dependency 'agent_alfred.retry'",
        ),
        (
            "openai_compatible.py",
            "import time\n",
            "Adapter imports forbidden policy/clock dependency 'time'",
        ),
        (
            "tools/bad.py",
            'SQL = "INSERT INTO agent_log (session_id) VALUES (?)"\n',
            "direct agent_log write outside runtime/recording.py or _schema/",
        ),
        (
            "tools/calendar.py",
            'SQL = "SELECT * FROM calendar_entries ORDER BY starts_at ASC"\n',
            "raw SQL ordering/comparison on starts_at/ends_at",
        ),
        (
            "memory/semantic/__init__.py",
            "def save(conn):\n    conn.commit()\n",
            "memory Store must not call .commit()",
        ),
        (
            "messages.py",
            "class ToolResultBatch:\n    pass\n",
            "banned domain anti-term 'ToolResultBatch'",
        ),
        (
            "runtime/bad.py",
            "def check(seq: int, state_revision: int) -> bool:\n"
            "    return seq == state_revision\n",
            "cross-axis operation mixes orthogonal revision clocks",
        ),
        (
            "usage_export.py",
            "from agent_alfred.runtime.accounting import _decimal_add\n",
            "cross-package import of private symbol "
            "'agent_alfred.runtime.accounting._decimal_add'",
        ),
    ],
)
def test_architecture_checker_rejects_boundary_and_domain_violations(
    tmp_path: Path,
    rel_path: str,
    source: str,
    expected_fragment: str,
) -> None:
    checker = _load_checker()
    pkg = _scaffold_tree(tmp_path)
    target = pkg / rel_path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(source, encoding="utf-8")

    errors = checker.validate_repo(tmp_path, include_domain_contracts=False)
    assert any(expected_fragment in err for err in errors), errors


def test_architecture_checker_allows_agent_log_in_recording_and_schema(
    tmp_path: Path,
) -> None:
    checker = _load_checker()
    pkg = _scaffold_tree(tmp_path)
    (pkg / "runtime" / "recording.py").write_text(
        'SQL = "INSERT INTO agent_log VALUES (1)"\n',
        encoding="utf-8",
    )
    (pkg / "_schema" / "migrations.py").write_text(
        'SQL = "UPDATE agent_log SET role = role"\n',
        encoding="utf-8",
    )
    assert checker.validate_repo(tmp_path, include_domain_contracts=False) == []


def test_architecture_checker_rejects_external_cdn_and_broken_links(
    tmp_path: Path,
) -> None:
    checker = _load_checker()
    pkg = _scaffold_tree(tmp_path)
    (pkg / "ops" / "static" / "app.js").write_text(
        'const s = "https://cdn.example.com/lib.js";\n'
        'const svg = "http://www.w3.org/2000/svg";\n',
        encoding="utf-8",
    )
    (tmp_path / "AGENTS.md").write_text(
        "See [missing](docs/does-not-exist.md).\n",
        encoding="utf-8",
    )
    errors = checker.validate_repo(tmp_path, include_domain_contracts=False)
    assert any("external URL 'https://cdn.example.com/lib.js'" in e for e in errors)
    assert not any("www.w3.org/2000/svg" in e for e in errors)
    assert any("broken relative markdown link" in e for e in errors)


def test_architecture_checker_detects_frozen_migration_tampering(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    checker = _load_checker()
    monkeypatch.setitem(checker.FROZEN_MIGRATION_DIGESTS, 1, "0" * 64)
    errors: list[str] = []
    checker.check_domain_contracts(errors)
    assert any("frozen migration v1" in e for e in errors), errors


def test_public_decimal_helpers_and_calendar_replay_mismatch_contract(
    tmp_path: Path,
) -> None:
    from decimal import Decimal

    from agent_alfred.model import ScriptedModel, ScriptedModelFactory
    from agent_alfred.pricing import decimal_add, valid_reported_decimal
    from agent_alfred.tools import ToolContext, ToolFailure, ToolSuccess
    from agent_alfred.tools.calendar import CalendarTools
    from agent_alfred.wiring import build_default_host

    total = decimal_add(
        Decimal("1000000000000000000000.00000000000012345"),
        Decimal("0.00000000000087655"),
    )
    assert total == Decimal("1000000000000000000000.00000000000100000")
    assert valid_reported_decimal(Decimal("0"))
    assert not valid_reported_decimal(Decimal("-0.01"))
    assert not valid_reported_decimal(Decimal("NaN"))
    assert not valid_reported_decimal(Decimal("1" * 4097))

    host = build_default_host(
        state_dir=tmp_path / "state",
        factory=ScriptedModelFactory(ScriptedModel([])),
    )
    try:
        svc = CalendarTools(
            host._file_tools.recording_store, host._file_tools._clock
        )
        ctx = ToolContext("run-1", 1, "same-call", "cli", float("inf"))
        first = svc.create(
            {"title": "sync", "starts_at": "2026-10-10T10:00:00Z"}, ctx
        )
        assert isinstance(first, ToolSuccess)
        replay = svc.create(
            {"title": "sync", "starts_at": "2026-10-10T10:00:00Z"}, ctx
        )
        assert isinstance(replay, ToolSuccess)
        mismatch = svc.create(
            {"title": "changed", "starts_at": "2026-10-10T10:00:00Z"}, ctx
        )
        assert isinstance(mismatch, ToolFailure)
        assert mismatch.code == "execution_error"
    finally:
        host.close()


def test_accounting_summary_separates_unrecorded_none_from_corrupt_tool_costs() -> None:
    from agent_alfred.runtime.accounting import summary

    result = summary(
        [
            {
                "coverage": [],
                "attempts": [],
                "tools": [
                    {"start_confirmation": "confirmed", "cost": None},
                    {"start_confirmation": "confirmed", "cost": {}},
                    {"start_confirmation": "confirmed", "cost": "corrupt-payload"},
                    {"start_confirmation": "confirmed", "cost": 42},
                    {
                        "start_confirmation": "confirmed",
                        "cost": {
                            "kind": "reported",
                            "service": 123,
                            "unit": "credits",
                            "units": "1",
                        },
                    },
                    {
                        "start_confirmation": "confirmed",
                        "cost": {
                            "kind": "reported",
                            "service": "tavily",
                            "unit": 999,
                            "units": "1",
                        },
                    },
                ],
            }
        ]
    )
    assert result["tool_cost_states"] == {
        "not_billable": 0,
        "reported": 0,
        "unknown": 4,
        "unrecorded": 2,
    }
    assert result["tool_costs"] == []
