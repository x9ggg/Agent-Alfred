"""Deterministic tests for core Python static type checking and nominal contracts."""

from __future__ import annotations

import subprocess
import sys
import textwrap
import tomllib
from pathlib import Path

import mypy.api
import pytest

_REPO = Path(__file__).resolve().parents[4]
_PYPROJECT = _REPO / "pyproject.toml"
_CI_WORKFLOW = _REPO / ".github" / "workflows" / "ci.yml"

REQUIRED_TYPED_CORE_FILES = (
    "src/agent_alfred/revisions.py",
    "src/agent_alfred/_schema/contracts.py",
    "src/agent_alfred/clock.py",
    "src/agent_alfred/messages.py",
    "src/agent_alfred/events.py",
    "src/agent_alfred/pricing.py",
    "src/agent_alfred/model.py",
    "src/agent_alfred/runtime/accounting.py",
)


@pytest.fixture(scope="module")
def mypy_cache_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return tmp_path_factory.mktemp("mypy_cache")


def _run_mypy_probe(
    probe_dir: Path,
    cache_dir: Path,
    name: str,
    source: str,
) -> tuple[str, str, int]:
    probe_file = probe_dir / f"{name}.py"
    probe_file.write_text(textwrap.dedent(source).lstrip(), encoding="utf-8")
    stdout, stderr, exit_status = mypy.api.run(
        [
            "--config-file",
            str(_PYPROJECT),
            "--cache-dir",
            str(cache_dir),
            str(probe_file),
        ]
    )
    assert "Cannot find implementation or library stub" not in stdout, stdout
    assert stderr == "", stderr
    return stdout, stderr, exit_status


def test_pyproject_and_ci_configure_strict_core_mypy() -> None:
    config = tomllib.loads(_PYPROJECT.read_text(encoding="utf-8"))
    dev_deps = config["project"]["optional-dependencies"]["dev"]
    assert any(
        dep == "mypy" or dep.startswith(("mypy>", "mypy=", "mypy<", "mypy~"))
        for dep in dev_deps
    ), dev_deps

    mypy_cfg = config["tool"]["mypy"]
    assert mypy_cfg["python_version"] == "3.14"
    for strict_flag in (
        "check_untyped_defs",
        "disallow_untyped_defs",
        "no_implicit_optional",
        "warn_redundant_casts",
        "warn_unused_ignores",
        "strict_equality",
    ):
        assert mypy_cfg.get(strict_flag) is True, strict_flag

    configured_files = set(mypy_cfg["files"])
    for required in REQUIRED_TYPED_CORE_FILES:
        assert required in configured_files, required

    ci_text = _CI_WORKFLOW.read_text(encoding="utf-8")
    static_section = ci_text.split("\n  static:\n", 1)[1].split(
        "\n  build-and-install:\n", 1
    )[0]
    assert "uv run --no-sync mypy" in static_section


def test_repository_mypy_configuration_passes(mypy_cache_dir: Path) -> None:
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "mypy",
            "--config-file",
            str(_PYPROJECT),
            "--cache-dir",
            str(mypy_cache_dir),
        ],
        cwd=_REPO,
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, (completed.stdout, completed.stderr)
    assert "Success: no issues found" in completed.stdout


def test_mypy_accepts_well_typed_orthogonal_revision_and_epistemic_probes(
    tmp_path: Path,
    mypy_cache_dir: Path,
) -> None:
    stdout, _, rc = _run_mypy_probe(
        tmp_path,
        mypy_cache_dir,
        "valid_contracts",
        """
        import sqlite3

        from agent_alfred._schema.activity import allocate_activity_revision
        from agent_alfred.events import SequencedEvent
        from agent_alfred.model import ModelError, Retryable, Usage
        from agent_alfred.outcomes import RunOutcome
        from agent_alfred.revisions import (
            ActivityRevision,
            EventSeq,
            MemoryRevision,
            ProtectionRevision,
            StateRevision,
        )


        def accept_event_seq(seq: EventSeq) -> int:
            return seq


        def accept_state_rev(rev: StateRevision) -> StateRevision:
            return rev


        def accept_activity_rev(conn: sqlite3.Connection) -> ActivityRevision:
            return allocate_activity_revision(conn)


        def inspect_event(event: SequencedEvent) -> EventSeq:
            accept_event_seq(event.seq)
            return event.seq


        def valid_epistemic_states() -> tuple[Retryable, RunOutcome, Usage]:
            err = ModelError(
                retryable="unknown",
                status_code=None,
                body_excerpt=None,
                attempt_id="a1",
            )
            outcome: RunOutcome = "interrupted"
            usage = Usage()
            _ = (
                MemoryRevision(1),
                ProtectionRevision(1),
                accept_state_rev(StateRevision(2)),
            )
            return err.retryable, outcome, usage
        """,
    )
    assert rc == 0, stdout


@pytest.mark.parametrize(
    ("probe_name", "expected_code", "snippet"),
    [
        (
            "event_seq_into_state_revision",
            "[arg-type]",
            """
            from agent_alfred.revisions import EventSeq, StateRevision


            def need_state(rev: StateRevision) -> int:
                return rev


            need_state(EventSeq(1))
            """,
        ),
        (
            "sequenced_event_seq_into_activity_revision",
            "[arg-type]",
            """
            from agent_alfred.events import SequencedEvent
            from agent_alfred.revisions import ActivityRevision


            def need_activity(rev: ActivityRevision) -> int:
                return rev


            def bad_projection(event: SequencedEvent) -> int:
                return need_activity(event.seq)
            """,
        ),
        (
            "allocated_activity_revision_into_memory_revision",
            "[arg-type]",
            """
            import sqlite3

            from agent_alfred._schema.activity import allocate_activity_revision
            from agent_alfred.revisions import MemoryRevision


            def need_memory(rev: MemoryRevision) -> int:
                return rev


            def bad_store_clock(conn: sqlite3.Connection) -> int:
                return need_memory(allocate_activity_revision(conn))
            """,
        ),
        (
            "strict_equality_rejects_state_vs_memory_revision",
            "[comparison-overlap]",
            """
            from agent_alfred.revisions import MemoryRevision, StateRevision


            def mixed_equality(s: StateRevision, m: MemoryRevision) -> bool:
                return s == m
            """,
        ),
        (
            "strict_equality_rejects_activity_vs_protection_revision",
            "[comparison-overlap]",
            """
            from agent_alfred.revisions import ActivityRevision, ProtectionRevision


            def mixed_protection(a: ActivityRevision, p: ProtectionRevision) -> bool:
                return a == p
            """,
        ),
        (
            "invalid_epistemic_retryable_literal",
            "[arg-type]",
            """
            from agent_alfred.model import ModelError


            def bad_error() -> ModelError:
                return ModelError(
                    retryable="supported",
                    status_code=500,
                    body_excerpt=None,
                    attempt_id="a1",
                )
            """,
        ),
        (
            "invalid_run_outcome_literal",
            "[arg-type]",
            """
            from agent_alfred.events import RunFinished


            def bad_finished() -> RunFinished:
                return RunFinished(outcome="supported")
            """,
        ),
    ],
)
def test_mypy_rejects_cross_axis_revisions_and_invalid_epistemic_states(
    tmp_path: Path,
    mypy_cache_dir: Path,
    probe_name: str,
    expected_code: str,
    snippet: str,
) -> None:
    stdout, _, rc = _run_mypy_probe(tmp_path, mypy_cache_dir, probe_name, snippet)
    assert rc != 0, f"expected mypy to reject {probe_name}, got:\n{stdout}"
    assert expected_code in stdout, stdout
