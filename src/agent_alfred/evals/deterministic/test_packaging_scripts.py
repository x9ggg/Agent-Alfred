"""Unit tests for packaging decoupling, CI sharding, and hardened scripts."""

from __future__ import annotations

import ast
import email.message
import hashlib
import importlib.util
import io
import json
import os
import subprocess
import sys
import tomllib
import urllib.error
import urllib.parse
import urllib.request
import urllib.response
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[4]
SCRIPTS = REPO / "scripts"


def _load_script(name: str):
    path = SCRIPTS / f"{name}.py"
    spec = importlib.util.spec_from_file_location(f"_script_{name}", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    old_path = list(sys.path)
    sys.path.insert(0, str(SCRIPTS))
    try:
        spec.loader.exec_module(module)
    finally:
        sys.path[:] = old_path
    return module


def _imported_modules(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                found.add(alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module:
            found.add(node.module)
    return found


# ---------------------------------------------------------------------------
# P2 proposal extraction, re-exports, and acceptance gates consistency
# ---------------------------------------------------------------------------


def test_p2_proposal_reexports_and_no_evals_imports():
    from agent_alfred.evals.acceptance import admission, budget
    from agent_alfred.p2 import proposal as p2_proposal

    assert admission.proposal is p2_proposal.proposal
    assert admission.validate_proposal_shape is p2_proposal.validate_proposal_shape
    assert budget.binding is p2_proposal.binding

    for rel in ("src/agent_alfred/p2/proposal.py", "src/agent_alfred/p2/authority.py"):
        imports = _imported_modules(REPO / rel)
        assert not any(
            name == "agent_alfred.evals" or name.startswith("agent_alfred.evals.")
            for name in imports
        ), (rel, imports)


def test_p2_proposal_handles_large_candidate_manifests():
    from agent_alfred.evals.acceptance.schema import digest
    from agent_alfred.p2.proposal import binding, proposal, validate_proposal_shape

    # Exceeds P2's 256 KiB wire cap to prove proposal._digest does not enforce it.
    large_files = {
        f"src/agent_alfred/mod_{i:04d}.py": {"kind": "file", "sha256": f"{i:064x}"}
        for i in range(4000)
    }
    batch = {
        "schema_version": 1,
        "simulation": True,
        "phase": "offline_fixture",
        "parent": None,
        "batch_id": "large-candidate-test",
        "candidate_id": "a" * 64,
        "cases": [],
        "rubric": {},
        "judge_profile": None,
        "candidate": {"files": large_files},
        "profiles": [
            {
                "id": "p1",
                "execution_policy": {"max_retries": 0},
                "product_models": [],
                "judge_model": {},
            }
        ],
        "authorization": {
            "max_requests": 1,
            "max_output_tokens": 16,
            "total_seconds": 60,
            "cost": {"amount": 0, "source": "test"},
        },
    }
    proposed = proposal(
        batch,
        output_scope="/tmp/scope",
        operations=["product"],
        nonce="0" * 32,
    )
    validate_proposal_shape(proposed)
    assert proposed["binding"] == binding(batch)
    assert proposed["candidate_manifest_digest"] == digest(batch["candidate"])


def test_acceptance_gates_engineering_excludes_evals_from_installed_package():
    from agent_alfred.evals.acceptance.gates import engineering

    prod_files = {
        "__init__.py": "1" * 64,
        "p2/proposal.py": "2" * 64,
    }
    candidate_files = {
        "src/agent_alfred/__init__.py": {"kind": "file", "sha256": "1" * 64},
        "src/agent_alfred/p2/proposal.py": {"kind": "file", "sha256": "2" * 64},
        "src/agent_alfred/evals/acceptance/gates.py": {
            "kind": "file",
            "sha256": "3" * 64,
        },
    }

    def _install_gate(platform: str, package_files: dict[str, str]):
        rows = []
        for kind in ("wheel", "sdist"):
            for mode in ("base", "mcp"):
                rows.append(
                    {
                        "artifact": f"agent_alfred-0.1.0.{kind}",
                        "kind": kind,
                        "mode": mode,
                        "artifact_sha256": "a" * 64,
                        "prefix": "/venv",
                        "import_path": "/venv/lib/site-packages/agent_alfred",
                        "python_path": "/venv/bin/python",
                        "cwd": "/outside",
                        "sys_path": ["/venv/lib/site-packages"],
                        "source_contamination": False,
                        "package_files": package_files,
                        "cli": "PASS",
                        "files": "PASS",
                        "database_dashboard": "PASS",
                        "configured": "PASS",
                        "unconfigured": "PASS",
                    }
                )
        log = "\n".join(json.dumps(r) for r in rows)
        return {
            "name": "installations",
            "platform": platform,
            "python": "3.14.7",
            "candidate_id": "cand-1",
            "environment": {"sqlite_shared_api": True},
            "command": ["python", "scripts/check_mcp_installations.py"],
            "started_at": "2026-09-20T00:00:00Z",
            "finished_at": "2026-09-20T00:00:01Z",
            "exit_code": 0,
            "log": log,
            "log_sha256": hashlib.sha256(log.encode()).hexdigest(),
            "source_root": "/source",
            "artifacts": {
                "agent_alfred-0.1.0.wheel": "a" * 64,
                "agent_alfred-0.1.0.sdist": "a" * 64,
            },
            "installations": rows,
        }

    batch = {
        "candidate_id": "cand-1",
        "candidate": {"files": candidate_files},
        "gates": [
            _install_gate("Ubuntu", prod_files),
            _install_gate("macOS", prod_files),
        ],
    }
    report = engineering(batch)
    install_gates = [g for g in report["gates"] if g["gate"].endswith(":installations")]
    assert len(install_gates) == 2
    assert all(g["verdict"] == "PASS" for g in install_gates), install_gates

    # Mismatch in a production file must still block.
    tampered = {**prod_files, "__init__.py": "f" * 64}
    batch["gates"][0] = _install_gate("Ubuntu", tampered)
    bad = engineering(batch)
    ubuntu_gate = next(g for g in bad["gates"] if g["gate"] == "Ubuntu:installations")
    assert "installed_candidate_mismatch" in ubuntu_gate["blockers"]


# ---------------------------------------------------------------------------
# ci_pytest_shard.py
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("spec", "expected"),
    [("1/1", (1, 1)), ("1/6", (1, 6)), ("6/6", (6, 6)), ("3/4", (3, 4))],
)
def test_ci_pytest_shard_parse_valid(spec, expected):
    mod = _load_script("ci_pytest_shard")
    assert mod.parse_shard_spec(spec) == expected


@pytest.mark.parametrize(
    "spec", ["", "0/6", "7/6", "1/0", "-1/6", "1/2/3", "abc", "1/", "/6", "1.0/6"]
)
def test_ci_pytest_shard_parse_invalid(spec):
    mod = _load_script("ci_pytest_shard")
    with pytest.raises(ValueError):
        mod.parse_shard_spec(spec)


def test_ci_pytest_shard_greedy_balance_and_determinism():
    mod = _load_script("ci_pytest_shard")
    sizes = {
        Path("test_huge_a.py"): 300_000,
        Path("test_huge_b.py"): 120_000,
        Path("test_huge_c.py"): 110_000,
        Path("test_huge_d.py"): 105_000,
        Path("test_med_1.py"): 40_000,
        Path("test_med_2.py"): 35_000,
        Path("test_small_1.py"): 5_000,
        Path("test_small_2.py"): 5_000,
    }
    files = list(sizes)
    buckets = mod.partition_files(files, 4, sizes=sizes)
    # Reversed input order must yield identical partition.
    assert buckets == mod.partition_files(list(reversed(files)), 4, sizes=sizes)

    flattened = [p for bucket in buckets for p in bucket]
    assert sorted(flattened) == sorted(files)
    assert len(flattened) == len(set(flattened))

    # The 4 largest files must each land in a distinct shard.
    heavy = {
        Path("test_huge_a.py"),
        Path("test_huge_b.py"),
        Path("test_huge_c.py"),
        Path("test_huge_d.py"),
    }
    assert all(len(heavy & set(bucket)) == 1 for bucket in buckets)


def test_ci_pytest_shard_real_suite_six_shards_cover_and_spread():
    mod = _load_script("ci_pytest_shard")
    test_dir = REPO / mod.DEFAULT_TEST_DIR
    all_files = mod.discover_test_files(test_dir)
    assert len(all_files) > 100

    buckets = mod.partition_files(all_files, 6)
    flattened = [p for bucket in buckets for p in bucket]
    assert sorted(flattened) == all_files
    assert len(flattened) == len(set(flattened))

    # Top 4 largest real deterministic files must land in distinct shards.
    largest_four = [
        p for p in sorted(all_files, key=lambda p: -p.stat().st_size)[:4]
    ]
    shard_of = {
        p: idx for idx, bucket in enumerate(buckets) for p in bucket
    }
    assert len({shard_of[p] for p in largest_four}) == 4


def test_ci_pytest_shard_list_only_and_empty_shard_and_arg_forwarding(
    tmp_path, monkeypatch, capsys
):
    mod = _load_script("ci_pytest_shard")
    f1 = tmp_path / "test_alpha.py"
    f2 = tmp_path / "test_beta.py"
    f1.write_text("def test_a():\n    assert True\n", encoding="utf-8")
    f2.write_text("def test_b():\n    assert True\n" * 5, encoding="utf-8")

    rc = mod.main(["--shard", "1/2", "--test-dir", str(tmp_path), "--list-only"])
    assert rc == 0
    lines = capsys.readouterr().out.strip().splitlines()
    assert lines == [f2.as_posix()]

    # Empty shard when total > len(files) must NOT invoke subprocess.run(pytest).
    called = []

    def fake_run(cmd, **kwargs):
        called.append((cmd, kwargs))
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(mod.subprocess, "run", fake_run)
    rc_empty = mod.main(["--shard", "3/3", "--test-dir", str(tmp_path)])
    assert rc_empty == 0
    assert called == []

    # Forwarded args pass cleanly before shard file paths.
    rc_run = mod.main(
        ["--shard", "1/2", "--test-dir", str(tmp_path), "--", "-q", "-k", "test_b"]
    )
    assert rc_run == 0
    assert len(called) == 1
    cmd = called[0][0]
    assert cmd[:3] == [sys.executable, "-m", "pytest"]
    assert cmd[3:] == ["-q", "-k", "test_b", f2.as_posix()]


# ---------------------------------------------------------------------------
# check_env_example.py duplicate keys
# ---------------------------------------------------------------------------


def test_check_env_example_rejects_duplicate_keys():
    mod = _load_script("check_env_example")
    text = "# comment\nFOO_KEY=\nBAR_KEY=\nFOO_KEY=\n"
    keys, errors = mod.parse_env_example(text)
    assert set(keys) == {"FOO_KEY", "BAR_KEY"}
    assert len(errors) == 1
    assert "duplicate key FOO_KEY" in errors[0]
    assert "line 2" in errors[0]
    assert ":4:" in errors[0]


def test_check_env_example_reports_secret_and_duplicate_together():
    mod = _load_script("check_env_example")
    text = "FOO_KEY=\nFOO_KEY=secret-value\n"
    _, errors = mod.parse_env_example(text)
    assert any("non-empty value" in e for e in errors)
    assert any("duplicate key FOO_KEY" in e for e in errors)


def test_check_env_example_accepts_unique_empty_keys():
    mod = _load_script("check_env_example")
    text = "# header\nA_KEY=\nB_KEY=  # inline comment\n"
    keys, errors = mod.parse_env_example(text)
    assert keys == {"A_KEY": "", "B_KEY": "# inline comment"}
    assert errors == []


# ---------------------------------------------------------------------------
# gen_prices.py hardening
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), float("-inf")])
def test_gen_prices_toml_value_rejects_non_finite_floats(bad):
    mod = _load_script("gen_prices")
    with pytest.raises(ValueError, match="non-finite"):
        mod.toml_value(bad)


def test_gen_prices_toml_value_accepts_valid_values():
    mod = _load_script("gen_prices")
    assert mod.toml_value(True) == "true"
    assert mod.toml_value(False) == "false"
    assert mod.toml_value(0.22) == "0.22"
    assert mod.toml_value(42) == "42"
    assert mod.toml_value("abc") == '"abc"'
    assert mod.toml_value(["a", 1, 2.5]) == '["a", 1, 2.5]'


def test_gen_prices_fetch_refuses_redirects_and_caps_response_size(monkeypatch):
    mod = _load_script("gen_prices")
    seen_paths: list[str] = []

    def fake_http_open(self, req):
        path = urllib.parse.urlsplit(req.full_url).path
        seen_paths.append(path)
        hdrs = email.message.Message()
        if path == "/redirect":
            hdrs["Location"] = "/target"
            resp = urllib.response.addinfourl(io.BytesIO(b""), hdrs, req.full_url, 302)
            resp.msg = "Found"
            return resp
        if path == "/redirect-308":
            hdrs["Location"] = "/target"
            resp = urllib.response.addinfourl(io.BytesIO(b""), hdrs, req.full_url, 308)
            resp.msg = "Permanent Redirect"
            return resp
        if path == "/target":
            resp = urllib.response.addinfourl(
                io.BytesIO(b'{"ok": true}'), hdrs, req.full_url, 200
            )
            resp.msg = "OK"
            return resp
        if path == "/big":
            body = json.dumps({"pad": "x" * 2048}).encode()
            resp = urllib.response.addinfourl(io.BytesIO(body), hdrs, req.full_url, 200)
            resp.msg = "OK"
            return resp
        if path == "/ok":
            hdrs["ETag"] = '"e1"'
            hdrs["Date"] = "Wed, 26 Aug 2026 00:00:00 GMT"
            resp = urllib.response.addinfourl(
                io.BytesIO(b'{"ok": 1}'), hdrs, req.full_url, 200
            )
            resp.msg = "OK"
            return resp
        resp = urllib.response.addinfourl(io.BytesIO(b""), hdrs, req.full_url, 404)
        resp.msg = "Not Found"
        return resp

    monkeypatch.setattr(urllib.request.HTTPHandler, "http_open", fake_http_open)

    base = "http://prices.invalid"
    with pytest.raises(urllib.error.HTTPError) as exc302:
        mod.fetch(f"{base}/redirect")
    assert exc302.value.code == 302
    assert "Refusing HTTP redirect" in exc302.value.reason

    with pytest.raises(urllib.error.HTTPError) as exc308:
        mod.fetch(f"{base}/redirect-308")
    assert exc308.value.code == 308

    assert "/target" not in seen_paths

    with pytest.raises(RuntimeError, match="exceeded maximum response size"):
        mod.fetch(f"{base}/big", max_bytes=1024)

    payload, etag, http_date = mod.fetch(f"{base}/ok", max_bytes=1024)
    assert payload == {"ok": 1}
    assert etag == '"e1"'
    assert http_date == "Wed, 26 Aug 2026 00:00:00 GMT"


def test_gen_prices_write_atomic_preserves_target_on_failure(tmp_path, monkeypatch):
    mod = _load_script("gen_prices")
    out = tmp_path / "prices.toml"
    mod.write_atomic(out, 'v = "first"\n')
    assert tomllib.loads(out.read_text(encoding="utf-8")) == {"v": "first"}
    assert [p.name for p in tmp_path.iterdir()] == ["prices.toml"]

    def fail_replace(src, dst):
        raise OSError("simulated replace failure")

    monkeypatch.setattr(os, "replace", fail_replace)
    with pytest.raises(OSError, match="simulated replace failure"):
        mod.write_atomic(out, 'v = "corrupt"\n')
    assert out.read_text(encoding="utf-8") == 'v = "first"\n'
    # Temp file must be cleaned up on failure.
    assert [p.name for p in tmp_path.iterdir()] == ["prices.toml"]


# ---------------------------------------------------------------------------
# check_mcp_everything.py decoupling
# ---------------------------------------------------------------------------


def test_check_mcp_everything_has_no_evals_import():
    from agent_alfred.messages import ToolCallBlock

    imports = _imported_modules(SCRIPTS / "check_mcp_everything.py")
    assert not any(
        name == "agent_alfred.evals" or name.startswith("agent_alfred.evals.")
        for name in imports
    ), imports

    mod = _load_script("check_mcp_everything")
    result = mod.calls(ToolCallBlock("c1", "echo", {"message": "hi"}))
    assert result.final_error is None
    assert result.attempts[0].attempt_id == "a-c1"
    assert result.response is not None
    assert result.response.blocks[0].name == "echo"
