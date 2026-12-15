"""Deterministic tests for scripts/check_architecture.py and domain invariants."""

from __future__ import annotations

import importlib.util
import subprocess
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


_BASELINE_INSTRUCTIONS = "# Agent-Alfred\n"


def _scaffold_tree(tmp_path: Path) -> Path:
    (tmp_path / "AGENTS.md").write_text(_BASELINE_INSTRUCTIONS, encoding="utf-8")
    (tmp_path / "CLAUDE.md").write_text(_BASELINE_INSTRUCTIONS, encoding="utf-8")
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
    agents_bytes = (_REPO / "AGENTS.md").read_bytes()
    claude_bytes = (_REPO / "CLAUDE.md").read_bytes()
    assert agents_bytes == claude_bytes
    assert len(agents_bytes) <= checker.MAX_ROOT_INSTRUCTION_BYTES == 1024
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
    (tmp_path / "README.md").write_text(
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


def test_root_instructions_reject_content_and_newline_drift(
    tmp_path: Path,
) -> None:
    checker = _load_checker()
    _scaffold_tree(tmp_path)
    (tmp_path / "AGENTS.md").write_bytes(b"# Agent-Alfred\n- Rule A\n")
    (tmp_path / "CLAUDE.md").write_bytes(b"# Agent-Alfred\n- Rule B\n")

    errors = checker.validate_repo(tmp_path, include_domain_contracts=False)
    assert any(
        "AGENTS.md and CLAUDE.md must be byte-for-byte identical" in e
        for e in errors
    ), errors

    (tmp_path / "AGENTS.md").write_bytes(b"# Agent-Alfred\r\n")
    (tmp_path / "CLAUDE.md").write_bytes(b"# Agent-Alfred\n")
    newline_errors = checker.validate_repo(
        tmp_path, include_domain_contracts=False
    )
    assert any(
        "AGENTS.md and CLAUDE.md must be byte-for-byte identical" in e
        for e in newline_errors
    ), newline_errors


def test_root_instructions_enforce_1024_byte_budget(tmp_path: Path) -> None:
    checker = _load_checker()
    _scaffold_tree(tmp_path)

    exact_budget = b"a" * 1023 + b"\n"
    assert len(exact_budget) == 1024
    (tmp_path / "AGENTS.md").write_bytes(exact_budget)
    (tmp_path / "CLAUDE.md").write_bytes(exact_budget)
    assert checker.validate_repo(tmp_path, include_domain_contracts=False) == []

    over_budget = b"a" * 1024 + b"\n"
    assert len(over_budget) == 1025
    (tmp_path / "AGENTS.md").write_bytes(over_budget)
    (tmp_path / "CLAUDE.md").write_bytes(over_budget)
    errors = checker.validate_repo(tmp_path, include_domain_contracts=False)
    assert any(
        "AGENTS.md: root instruction size 1025 bytes exceeds 1024-byte budget"
        in e
        for e in errors
    ), errors
    assert any(
        "CLAUDE.md: root instruction size 1025 bytes exceeds 1024-byte budget"
        in e
        for e in errors
    ), errors

    multibyte = ("é" * 513).encode("utf-8")
    assert len("é" * 513) < 1024 < len(multibyte)
    (tmp_path / "AGENTS.md").write_bytes(multibyte)
    (tmp_path / "CLAUDE.md").write_bytes(multibyte)
    utf8_errors = checker.validate_repo(
        tmp_path, include_domain_contracts=False
    )
    assert any("AGENTS.md: root instruction size" in e for e in utf8_errors)
    assert any("CLAUDE.md: root instruction size" in e for e in utf8_errors)


@pytest.mark.parametrize(
    "missing_names",
    [
        ("AGENTS.md",),
        ("CLAUDE.md",),
        ("AGENTS.md", "CLAUDE.md"),
    ],
)
def test_root_instructions_reject_missing_files(
    tmp_path: Path,
    missing_names: tuple[str, ...],
) -> None:
    checker = _load_checker()
    _scaffold_tree(tmp_path)
    for name in missing_names:
        (tmp_path / name).unlink()

    errors = checker.validate_repo(tmp_path, include_domain_contracts=False)
    for name in missing_names:
        assert any(
            f"{name}: missing required root instruction file" in e
            for e in errors
        ), errors


def test_markdown_allowlist_accepts_approved_files_and_ignores_ephemeral_dirs(
    tmp_path: Path,
) -> None:
    checker = _load_checker()
    _scaffold_tree(tmp_path)
    (tmp_path / "README.md").write_text("# Agent-Alfred\n", encoding="utf-8")
    skill = tmp_path / "docs" / "examples" / "skills" / "checklist" / "SKILL.md"
    skill.parent.mkdir(parents=True)
    skill.write_text(
        "---\nname: checklist\ndescription: sample\n---\n",
        encoding="utf-8",
    )

    ephemeral_dirs = (
        ".git",
        ".venv",
        "node_modules",
        "output",
        "dist",
        ".scratch",
        "tmp",
        "__pycache__",
        ".pytest_cache",
        ".mypy_cache",
        ".ruff_cache",
        ".tox",
        "build",
        "src/agent_alfred.egg-info",
    )
    for rel_dir in ephemeral_dirs:
        ignored = tmp_path / rel_dir
        (ignored / ".cursor").mkdir(parents=True, exist_ok=True)
        (ignored / "README.md").write_text(
            "Ignored [broken](does-not-exist.md)\n",
            encoding="utf-8",
        )
        (ignored / "rule.mdc").write_text("ignored\n", encoding="utf-8")

    assert checker.validate_repo(tmp_path, include_domain_contracts=False) == []


@pytest.mark.parametrize(
    "rel_path",
    [
        "src/agent_alfred/CONTEXT.md",
        "docs/agents/guide.md",
        "docs/adr/0001-sync.md",
        "docs/specs/plan.md",
        ".cursor/rules/rule.mdc",
        ".claude/commands/review.md",
        "NOTES.MD",
    ],
)
def test_markdown_allowlist_rejects_unapproved_prose_files(
    tmp_path: Path,
    rel_path: str,
) -> None:
    checker = _load_checker()
    _scaffold_tree(tmp_path)
    target = tmp_path / rel_path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text("# Unapproved prose\n", encoding="utf-8")

    errors = checker.validate_repo(tmp_path, include_domain_contracts=False)
    assert any(
        f"{rel_path}: unapproved markdown/prose file "
        "(not in ALLOWED_MARKDOWN_PATHS)" in e
        for e in errors
    ), errors


@pytest.mark.parametrize(
    "rel_dir",
    [".cursor", ".claude", "src/.cursor", "src/.claude"],
)
def test_markdown_allowlist_rejects_agent_rules_directories(
    tmp_path: Path,
    rel_dir: str,
) -> None:
    checker = _load_checker()
    _scaffold_tree(tmp_path)
    rule_dir = tmp_path / rel_dir
    rule_dir.mkdir(parents=True, exist_ok=True)
    (rule_dir / "settings.json").write_text("{}\n", encoding="utf-8")

    errors = checker.validate_repo(tmp_path, include_domain_contracts=False)
    assert any(
        f"{rel_dir}: forbidden agent-rules directory" in e for e in errors
    ), errors


def test_markdown_allowlist_permits_only_untracked_root_claude_settings_local(
    tmp_path: Path,
) -> None:
    checker = _load_checker()
    _scaffold_tree(tmp_path)
    claude_dir = tmp_path / ".claude"
    claude_dir.mkdir()
    settings_local = claude_dir / "settings.local.json"
    settings_local.write_text('{"permissions": {"allow": []}}\n', encoding="utf-8")

    assert checker.validate_repo(tmp_path, include_domain_contracts=False) == []

    # Nested .claude/settings.local.json and .cursor/settings.local.json still fail.
    for forbidden_dir in ("src/.claude", ".cursor"):
        nested = tmp_path / forbidden_dir
        nested.mkdir(parents=True)
        (nested / "settings.local.json").write_text("{}\n", encoding="utf-8")
        nested_errors = checker.validate_repo(
            tmp_path, include_domain_contracts=False
        )
        assert any(
            f"{forbidden_dir}: forbidden agent-rules directory" in e
            for e in nested_errors
        ), nested_errors
        (nested / "settings.local.json").unlink()
        nested.rmdir()

    # Any extra sibling file or subdirectory inside root .claude/ rejects .claude.
    extra_json = claude_dir / "settings.json"
    extra_json.write_text("{}\n", encoding="utf-8")
    json_errors = checker.validate_repo(tmp_path, include_domain_contracts=False)
    assert any(
        ".claude: forbidden agent-rules directory '.claude'" in e
        for e in json_errors
    ), json_errors
    extra_json.unlink()

    extra_cmd = claude_dir / "commands" / "x.md"
    extra_cmd.parent.mkdir()
    extra_cmd.write_text("# command\n", encoding="utf-8")
    cmd_errors = checker.validate_repo(tmp_path, include_domain_contracts=False)
    assert any(
        ".claude: forbidden agent-rules directory '.claude'" in e
        for e in cmd_errors
    ), cmd_errors
    assert any(
        ".claude/commands/x.md: unapproved markdown/prose file" in e
        for e in cmd_errors
    ), cmd_errors
    extra_cmd.unlink()
    extra_cmd.parent.rmdir()

    # In a git repository, untracked .claude/settings.local.json passes, while
    # git-tracked .claude/settings.local.json is rejected.
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    assert checker.validate_repo(tmp_path, include_domain_contracts=False) == []

    subprocess.run(
        ["git", "-C", str(tmp_path), "add", "-f", ".claude/settings.local.json"],
        check=True,
    )
    tracked_errors = checker.validate_repo(
        tmp_path, include_domain_contracts=False
    )
    assert any(
        ".claude: forbidden agent-rules directory '.claude'" in e
        for e in tracked_errors
    ), tracked_errors
