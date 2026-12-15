"""Enforce architectural, schema, type, and boundary invariants. No network."""

from __future__ import annotations

import ast
import hashlib
import inspect
import json
import os
import re
import sqlite3
import subprocess
import sys
from dataclasses import MISSING, fields
from pathlib import Path
from typing import get_args, get_type_hints

from _common import SKIP_DIRS, read_utf8, repo_root

SRC_ROOT = Path(__file__).resolve().parents[1] / "src"
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))

ADAPTER_MODULES = (
    "openai_compatible.py",
    "openai_wire.py",
    "anthropic_native.py",
    "adapter_common.py",
)

FORBIDDEN_ADAPTER_IMPORTS = frozenset(
    {
        "time",
        "datetime",
        "sqlite3",
        "agent_alfred.clock",
        "agent_alfred.retry",
        "agent_alfred.stream_fallback",
        "agent_alfred.loop",
        "agent_alfred.runtime",
    }
)

FORBIDDEN_LOOP_IMPORTS = frozenset(
    {
        "openai",
        "anthropic",
        "httpx2",
        "httpcore2",
        "sqlite3",
        "agent_alfred.openai_compatible",
        "agent_alfred.openai_wire",
        "agent_alfred.anthropic_native",
        "agent_alfred.retry",
        "agent_alfred.stream_fallback",
        "agent_alfred.endpoints",
        "agent_alfred.gateway",
    }
)

BANNED_IDENTIFIERS = frozenset(
    {
        "ToolResultBatch",
        "max_iterations",
        "current_session",
        "active_session",
    }
)

REVISION_AXES = frozenset(
    {
        "seq",
        "state_revision",
        "activity_revision",
        "memory_revision",
        "protection_revision",
    }
)

ALLOWED_STATIC_URLS = frozenset({"http://www.w3.org/2000/svg"})

MAX_ROOT_INSTRUCTION_BYTES = 1024

ROOT_INSTRUCTION_FILES = ("AGENTS.md", "CLAUDE.md")

ALLOWED_MARKDOWN_PATHS = frozenset(
    {
        "AGENTS.md",
        "CLAUDE.md",
        "README.md",
        "docs/examples/skills/checklist/SKILL.md",
    }
)

FORBIDDEN_AGENT_RULE_DIRS = frozenset({".cursor", ".claude"})

DOC_SCAN_SKIP_DIRS = SKIP_DIRS | frozenset(
    {
        "node_modules",
        "output",
        "dist",
        ".scratch",
        "tmp",
        ".pytest_cache",
        ".mypy_cache",
        ".ruff_cache",
        ".tox",
        "build",
    }
)

ALLOWED_PRIVATE_CROSS_IMPORTS = frozenset(
    {
        (
            "src/agent_alfred/runtime/host.py",
            "agent_alfred.custom_catalog",
            "_ResponseSlot",
        ),
        (
            "src/agent_alfred/runtime/host.py",
            "agent_alfred.custom_http",
            "_BorrowedTransport",
        ),
    }
)

FROZEN_MIGRATION_DIGESTS: dict[int, str] = {
    1: "a8900e055222ba71488da06199069507a930cdfd7675dde503fd2582ee6eda20",
    2: "95fe011f480b1fda6a9a27dcd1b518d1d78eb9a99e6a763ed0c4cfc8d9897ae6",
    3: "73df93862c2b3da59c461d5c119e29b75851cff164f890d5aad66ca53a5ba583",
    4: "67f60a5eea730767bce315092e74a6416436e2ef83ff2d2d1c737a8c375c3d61",
    5: "62f4b594a88f041910a6a5bb21da539205808168a02b15f4ef850b4063310cf4",
    6: "8894179db4384da840a7347a52ae50b857fbda6bb871afa14c644b8bd1ab147b",
    7: "d016ed9877be47f1e1fa77a315d3c789675111102f82cb8d735eae64dc3f4a0a",
    8: "52a177935761456ea07dfd3dd053d54551bd8d7b8799723979fb5deb9bafdfe0",
    9: "524c3c11f846f7bb92d2199b3ca3ec3daff4fa11ae9bdd7c76bf63c3eef93314",
    10: "31d611393a2a1162847b6756a7025794717fc3647eac9fec8bca438f0ea79ed9",
    11: "c2cbf27bf865ddf6a7912f939af5057d09a414200165b3db6e4958830dbcafdb",
    12: "d4b7471f842564d8081d94b5f2d0026657d02f2601a0173b977e22120f1526ca",
    13: "8cdd200bf6ba1d49341798f829536c37ebcee6769161ba6b2bf8278cc85c33f6",
    14: "4c8f83d2635f318896fa0d3f79bc64394ca5e996d5683cb4c1e6c46a123b0928",
    15: "d39fc26af56c0007b75d437eee83f22b520a7161fa8226941ef3a494c41c243b",
    16: "0ae828b5fe3b335e1bc69627f507318a9040e752d5608bda7300eb8d1755af35",
    17: "78613ee8e59b66f80e58ab17a69824e1329d106e0ef084884afbe2d519b4238f",
    18: "1de18e01a1e4a559f384fbfc75342580ab80d932551257ba1c0bf6f78aa7acee",
    19: "8c1f068fc12ed1739e930ce5e521f83e8e2374525aeaa8e5c9d916ea9972ab86",
    20: "3944db763f696b0c96ee852fb9c2a76a61d89d0089a39221c8da882fba5b5c55",
    21: "c2cc78c0204ce72dc4077b4dccebee05601a4c2e9f8f57c88832141a103662f4",
}

_AGENT_LOG_WRITE_RE = re.compile(
    r"\b(?:INSERT\s+INTO|UPDATE|DELETE\s+FROM)\s+agent_log\b",
    re.IGNORECASE,
)
_CALENDAR_ORDER_RE = re.compile(
    r"ORDER\s+BY\s+[^;\"']*?\b(?:starts_at|ends_at)\b"
    r"|\b(?:starts_at|ends_at)\s*(?:>=|<=|<|>|BETWEEN)\b",
    re.IGNORECASE,
)
_EXTERNAL_URL_RE = re.compile(r"https?://[^\s\"'<>)]+")
_MD_LINK_RE = re.compile(r"!?\[[^\]]*\]\(([^)]+)\)")


def _iter_python_files(base: Path, *, include_evals: bool) -> list[Path]:
    out: list[Path] = []
    if not base.is_dir():
        return out
    for path in sorted(base.rglob("*.py")):
        if any(part in SKIP_DIRS for part in path.parts):
            continue
        if not include_evals and "evals" in path.parts:
            continue
        out.append(path)
    return out


def _imported_modules(tree: ast.AST, current_package: str) -> list[tuple[int, str]]:
    found: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                found.append((node.lineno, alias.name))
        elif isinstance(node, ast.ImportFrom):
            base = node.module or ""
            if node.level > 0:
                parts = current_package.split(".")
                keep = max(0, len(parts) - (node.level - 1))
                prefix = ".".join(parts[:keep])
                base = f"{prefix}.{base}".strip(".") if base else prefix
            if base:
                found.append((node.lineno, base))
                for alias in node.names:
                    found.append((node.lineno, f"{base}.{alias.name}"))
    return found


def _matches_forbidden(module_name: str, forbidden: frozenset[str]) -> str | None:
    for item in forbidden:
        if module_name == item or module_name.startswith(f"{item}."):
            return item
    return None


def check_source_trees(root: Path, errors: list[str]) -> None:
    pkg = root / "src" / "agent_alfred"
    if not (pkg / "py.typed").is_file():
        errors.append("src/agent_alfred/py.typed: missing PEP 561 py.typed marker")

    for path in _iter_python_files(pkg, include_evals=True):
        rel = path.relative_to(root).as_posix()
        text = read_utf8(path, errors, rel)
        if text is None:
            continue
        try:
            tree = ast.parse(text, filename=rel)
        except SyntaxError as exc:
            errors.append(f"{rel}:{exc.lineno}: syntax error: {exc.msg}")
            continue

        rel_pkg = path.relative_to(root / "src").with_suffix("").parts
        pkg_name = ".".join(rel_pkg[:-1]) if path.name != "__init__.py" else ".".join(
            rel_pkg[:-1]
        )

        # 1. ADR-0001: synchronous package, no async/await/asyncio.
        for node in ast.walk(tree):
            if isinstance(
                node,
                (ast.AsyncFunctionDef, ast.AsyncFor, ast.AsyncWith, ast.Await),
            ):
                errors.append(
                    f"{rel}:{node.lineno}: async syntax {type(node).__name__} "
                    "is forbidden (synchronous core invariant)"
                )
        for lineno, mod in _imported_modules(tree, pkg_name):
            if mod == "asyncio" or mod.startswith("asyncio."):
                errors.append(
                    f"{rel}:{lineno}: importing asyncio is forbidden "
                    "(synchronous core invariant)"
                )

        if "evals" in path.parts:
            continue

        # 2. Loop provider and strategy agnosticism.
        if path.is_relative_to(pkg / "loop"):
            for lineno, mod in _imported_modules(tree, pkg_name):
                hit = _matches_forbidden(mod, FORBIDDEN_LOOP_IMPORTS)
                if hit is not None:
                    errors.append(
                        f"{rel}:{lineno}: loop module imports forbidden "
                        f"dependency {hit!r}"
                    )

        # 3. Adapter wire-only purity.
        if path.parent == pkg and path.name in ADAPTER_MODULES:
            for lineno, mod in _imported_modules(tree, pkg_name):
                hit = _matches_forbidden(mod, FORBIDDEN_ADAPTER_IMPORTS)
                if hit is not None:
                    errors.append(
                        f"{rel}:{lineno}: Adapter imports forbidden policy/clock "
                        f"dependency {hit!r}"
                    )

        # 4. Exclusive agent_log writer.
        allowed_agent_log = path == (pkg / "runtime" / "recording.py") or (
            path.is_relative_to(pkg / "_schema")
        )
        if not allowed_agent_log:
            for match in _AGENT_LOG_WRITE_RE.finditer(text):
                lineno = text[: match.start()].count("\n") + 1
                errors.append(
                    f"{rel}:{lineno}: direct agent_log write outside "
                    "runtime/recording.py or _schema/"
                )

        # 5. Calendar aware-instant ordering (never lexicographical SQL order/range).
        for match in _CALENDAR_ORDER_RE.finditer(text):
            lineno = text[: match.start()].count("\n") + 1
            errors.append(
                f"{rel}:{lineno}: raw SQL ordering/comparison on "
                f"starts_at/ends_at ({match.group(0)!r}); parse aware UTC instants"
            )

        # 6. ADR-0009: memory Store backends never commit/rollback caller txns.
        is_memory_store = path == (pkg / "memory" / "storage.py") or any(
            path.is_relative_to(pkg / "memory" / sub)
            for sub in ("semantic", "episodic", "procedural")
        )
        if is_memory_store:
            for node in ast.walk(tree):
                if (
                    isinstance(node, ast.Call)
                    and isinstance(node.func, ast.Attribute)
                    and node.func.attr in ("commit", "rollback")
                ):
                    errors.append(
                        f"{rel}:{node.lineno}: memory Store must not call "
                        f".{node.func.attr}() (caller owns local transaction)"
                    )

        # 7, 8 & 9. Banned glossary anti-terms, cross-axis revision mixing,
        # and cross-package private helper imports.
        cur_pkg = ".".join(("agent_alfred", *path.relative_to(pkg).parts[:-1]))
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.ImportFrom)
                and node.level == 0
                and node.module
                and node.module.startswith("agent_alfred")
                and not node.module.startswith(
                    ("agent_alfred.adapter_common", "agent_alfred._schema")
                )
            ):
                target_pkg = (
                    node.module.rsplit(".", 1)[0]
                    if "." in node.module
                    else node.module
                )
                if cur_pkg not in (target_pkg, node.module):
                    for alias in node.names:
                        if (
                            alias.name.startswith("_")
                            and (rel, node.module, alias.name)
                            not in ALLOWED_PRIVATE_CROSS_IMPORTS
                        ):
                            errors.append(
                                f"{rel}:{node.lineno}: cross-package import of "
                                f"private symbol '{node.module}.{alias.name}'"
                            )
            elif isinstance(node, (ast.ClassDef, ast.FunctionDef)):
                if node.name in BANNED_IDENTIFIERS:
                    errors.append(
                        f"{rel}:{node.lineno}: banned domain anti-term "
                        f"{node.name!r}"
                    )
            elif isinstance(node, ast.arg) and node.arg in BANNED_IDENTIFIERS:
                errors.append(
                    f"{rel}:{node.lineno}: banned domain anti-term parameter "
                    f"{node.arg!r}"
                )
            elif isinstance(node, ast.AnnAssign) and isinstance(
                node.target, ast.Name
            ):
                if node.target.id in BANNED_IDENTIFIERS:
                    errors.append(
                        f"{rel}:{node.lineno}: banned domain anti-term attribute "
                        f"{node.target.id!r}"
                    )
            elif isinstance(node, (ast.Compare, ast.BinOp)):
                axes_used: set[str] = set()
                for sub in ast.walk(node):
                    if isinstance(sub, ast.Name) and sub.id in REVISION_AXES:
                        axes_used.add(sub.id)
                    elif isinstance(sub, ast.Attribute) and sub.attr in REVISION_AXES:
                        axes_used.add(sub.attr)
                if len(axes_used) > 1:
                    joined = ", ".join(sorted(axes_used))
                    errors.append(
                        f"{rel}:{node.lineno}: cross-axis operation mixes "
                        f"orthogonal revision clocks ({joined})"
                    )


def check_domain_contracts(errors: list[str]) -> None:
    from agent_alfred import messages, model, revisions, schema
    from agent_alfred._schema import contracts as schema_contracts
    from agent_alfred.endpoint_definitions import EndpointDefinition
    from agent_alfred.gateway.web import frames
    from agent_alfred.memory import types as memory_types
    from agent_alfred.tools import Effect, Tool

    # Message & Block baseline (ADR-0002)
    if get_args(messages.Role) != ("user", "assistant"):
        errors.append(
            f"messages.Role must be ('user', 'assistant'), got "
            f"{get_args(messages.Role)!r}"
        )
    expected_blocks = (
        messages.TextBlock,
        messages.ThinkingBlock,
        messages.ToolCallBlock,
        messages.ToolResultBlock,
    )
    if get_args(messages.Block) != expected_blocks:
        errors.append("messages.Block must contain exact 4 canonical block types")

    # Tool static purity & orthogonal authorization (ADR-0005)
    if not Tool.__dataclass_params__.frozen:
        errors.append("tools.Tool must be a frozen dataclass")
    forbidden_tool_fields = {
        "authorized",
        "authorization",
        "permission",
        "enabled",
        "requires_opt_in",
    }
    overlap = {f.name for f in fields(Tool)} & forbidden_tool_fields
    if overlap:
        errors.append(
            f"tools.Tool must not hold runtime authorization fields: {sorted(overlap)}"
        )
    if get_args(Effect) != ("local_read", "local_write", "external"):
        errors.append(f"tools.Effect unexpected values: {get_args(Effect)!r}")
    if "local_read" in schema_contracts.LEDGERED_EFFECTS:
        errors.append("_schema.contracts.LEDGERED_EFFECTS must exclude 'local_read'")

    # EndpointDefinition wire_style separation (ADR-0021)
    if "wire_style" in {f.name for f in fields(EndpointDefinition)}:
        errors.append(
            "EndpointDefinition must not carry wire_style (belongs on models)"
        )

    # Usage defaults to None, never 0
    for f in fields(model.Usage):
        if f.name == "raw":
            continue
        if f.default is not None or f.default_factory is not MISSING:
            errors.append(
                f"model.Usage.{f.name} must default to None, not {f.default!r}"
            )

    # Opaque relevance & MemoryId NewType (ADR-0008)
    if not hasattr(memory_types.MemoryId, "__supertype__"):
        errors.append("memory.types.MemoryId must remain a distinct NewType")
    for cls in (memory_types.FactHit, memory_types.EpisodeHit):
        rel_hint = get_type_hints(cls).get("relevance")
        if rel_hint != (str | None):
            errors.append(
                f"{cls.__name__}.relevance must be str | None, got {rel_hint!r}"
            )

    # Distinct NewTypes for all 5 orthogonal revision clocks
    rev_types = (
        revisions.EventSeq,
        revisions.StateRevision,
        revisions.ActivityRevision,
        revisions.MemoryRevision,
        revisions.ProtectionRevision,
    )
    if len(set(rev_types)) != 5 or any(
        not hasattr(t, "__supertype__") for t in rev_types
    ):
        errors.append("revisions.py must define 5 distinct NewType revision clocks")

    # Non-domain SSE frames carry no seq or checkpoint id (ADR-0025)
    samples = (
        frames.deltas_dropped_notice(1),
        frames.replay_gap_notice(
            reason="too_old",
            requested_seq=1,
            oldest_seq=2,
            high_water_seq=3,
            current_run_state="absent",
        ),
        frames.state_patch_frames({"process_instance_id": "inst", "state_revision": 1}),
        frames.memory_patch_frames(
            {"process_instance_id": "inst", "memory_revision": 1}
        ),
        frames.protection_patch_frames(
            {"process_instance_id": "inst", "protection_revision": 1}
        ),
    )
    for prepared in samples:
        if prepared.seq is not None or prepared.id_line != b"":
            errors.append("non-domain SSE frame must not allocate seq or SSE id_line")
        wire = prepared.wire_bytes().decode("utf-8")
        if "\nid:" in wire or wire.startswith("id:"):
            errors.append("non-domain SSE wire output must not emit id: line")
        for line in wire.splitlines():
            if line.startswith("data: "):
                payload = json.loads(line.removeprefix("data: "))
                if "seq" in payload:
                    errors.append("non-domain SSE JSON payload must not include 'seq'")

    # SQLite schema invariants: hard forgetting (ADR-0007) & orthogonal phase/outcome
    conn = sqlite3.connect(":memory:")
    try:
        schema.migrate(conn)
        for table in ("facts", "episodes"):
            cols = {
                row[1]
                for row in conn.execute(f"PRAGMA table_info({table})").fetchall()
            }
            soft_delete = cols & {"deleted_at", "is_deleted", "deleted", "archived_at"}
            if soft_delete:
                errors.append(
                    f"SQLite table {table!r} contains forbidden soft-delete column(s): "
                    f"{sorted(soft_delete)}"
                )
        run_cols = {
            row[1] for row in conn.execute("PRAGMA table_info(runs)").fetchall()
        }
        if "status" in run_cols or not {"phase", "outcome"}.issubset(run_cols):
            errors.append(
                "SQLite table 'runs' must keep orthogonal 'phase' and 'outcome' "
                "without a collapsed 'status' column"
            )
    finally:
        conn.close()

    # Frozen migration immutability across all published migrations (v1..v21)
    by_version = {m.version: m for m in schema.MIGRATIONS}
    for version, expected_digest in sorted(FROZEN_MIGRATION_DIGESTS.items()):
        mig = by_version.get(version)
        if mig is None:
            errors.append(f"frozen migration v{version} is missing from MIGRATIONS")
            continue
        norm_ast = ast.dump(
            ast.parse(inspect.getsource(mig.apply)),
            include_attributes=False,
        )
        payload = (
            f"{mig.version}|{mig.apply.__name__}|{mig.managed_objects!r}|{norm_ast}"
        )
        actual_digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
        if actual_digest != expected_digest:
            errors.append(
                f"frozen migration v{version} ({mig.apply.__name__}) was modified in "
                "place; add a new migration version instead"
            )


def check_static_assets(root: Path, errors: list[str]) -> None:
    static_dir = root / "src" / "agent_alfred" / "ops" / "static"
    if not static_dir.is_dir():
        return
    for path in sorted(static_dir.rglob("*")):
        if not path.is_file() or path.suffix not in {".html", ".css", ".js"}:
            continue
        rel = path.relative_to(root).as_posix()
        text = read_utf8(path, errors, rel)
        if text is None:
            continue
        for match in _EXTERNAL_URL_RE.finditer(text):
            url = match.group(0)
            if url not in ALLOWED_STATIC_URLS:
                lineno = text[: match.start()].count("\n") + 1
                errors.append(
                    f"{rel}:{lineno}: external URL {url!r} forbidden in same-origin "
                    "Dashboard assets"
                )


def _is_ignored_doc_scan_dir(name: str) -> bool:
    return name in DOC_SCAN_SKIP_DIRS or name.endswith(".egg-info")


def check_root_instructions(root: Path, errors: list[str]) -> None:
    try:
        root_entries = set(os.listdir(root)) if root.is_dir() else set()
    except OSError:
        root_entries = set()
    raw_by_name: dict[str, bytes] = {}
    for name in ROOT_INSTRUCTION_FILES:
        path = root / name
        if name not in root_entries or not path.is_file():
            errors.append(f"{name}: missing required root instruction file")
            continue
        try:
            raw = path.read_bytes()
        except OSError as exc:
            errors.append(f"{name}: cannot read file: {exc}")
            continue
        try:
            raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            errors.append(f"{name}: not valid UTF-8: {exc}")
        if len(raw) > MAX_ROOT_INSTRUCTION_BYTES:
            errors.append(
                f"{name}: root instruction size {len(raw)} bytes exceeds "
                f"{MAX_ROOT_INSTRUCTION_BYTES}-byte budget "
                "(MAX_ROOT_INSTRUCTION_BYTES)"
            )
        raw_by_name[name] = raw

    if len(raw_by_name) == len(ROOT_INSTRUCTION_FILES):
        agents_raw = raw_by_name["AGENTS.md"]
        claude_raw = raw_by_name["CLAUDE.md"]
        if agents_raw != claude_raw:
            errors.append(
                "AGENTS.md and CLAUDE.md must be byte-for-byte identical "
                f"(got {len(agents_raw)} vs {len(claude_raw)} bytes; "
                "root instruction content drift)"
            )


def _is_git_tracked(root: Path, rel_posix: str) -> bool:
    if not (root / ".git").exists():
        return False
    try:
        proc = subprocess.run(
            ["git", "-C", str(root), "ls-files", "--", rel_posix],
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError:
        return True
    if proc.returncode != 0:
        stderr = (proc.stderr or "").lower()
        return "not a git repository" not in stderr
    return bool(proc.stdout.strip())


def _is_allowed_local_claude_dir(root: Path, candidate: Path) -> bool:
    if (
        candidate != root / ".claude"
        or candidate.is_symlink()
        or not candidate.is_dir()
    ):
        return False
    try:
        entries = os.listdir(candidate)
    except OSError:
        return False
    if entries != ["settings.local.json"]:
        return False
    settings_local = candidate / "settings.local.json"
    if settings_local.is_symlink() or not settings_local.is_file():
        return False
    return not _is_git_tracked(root, ".claude")


def check_markdown_allowlist(root: Path, errors: list[str]) -> None:
    if not root.is_dir():
        return
    for dirpath, dirnames, filenames in os.walk(
        root, topdown=True, followlinks=False
    ):
        dirnames[:] = sorted(
            d for d in dirnames if not _is_ignored_doc_scan_dir(d)
        )
        cur_dir = Path(dirpath)
        allowed_local_dirs: set[str] = set()
        for dirname in dirnames:
            if dirname in FORBIDDEN_AGENT_RULE_DIRS:
                candidate_dir = cur_dir / dirname
                if _is_allowed_local_claude_dir(root, candidate_dir):
                    allowed_local_dirs.add(dirname)
                    continue
                rel_dir = candidate_dir.relative_to(root).as_posix()
                errors.append(
                    f"{rel_dir}: forbidden agent-rules directory {dirname!r}"
                )
        if allowed_local_dirs:
            dirnames[:] = [d for d in dirnames if d not in allowed_local_dirs]
        for filename in sorted(filenames):
            file_path = cur_dir / filename
            rel_file = file_path.relative_to(root).as_posix()
            if filename in FORBIDDEN_AGENT_RULE_DIRS:
                errors.append(
                    f"{rel_file}: forbidden agent-rules entry {filename!r}"
                )
            if Path(filename).suffix.lower() in {".md", ".mdc"}:
                if rel_file not in ALLOWED_MARKDOWN_PATHS:
                    errors.append(
                        f"{rel_file}: unapproved markdown/prose file "
                        "(not in ALLOWED_MARKDOWN_PATHS)"
                    )


def _iter_active_markdown_files(root: Path) -> list[Path]:
    out: list[Path] = []
    if not root.is_dir():
        return out
    for dirpath, dirnames, filenames in os.walk(
        root, topdown=True, followlinks=False
    ):
        dirnames[:] = sorted(
            d for d in dirnames if not _is_ignored_doc_scan_dir(d)
        )
        cur_dir = Path(dirpath)
        for filename in sorted(filenames):
            path = cur_dir / filename
            if Path(filename).suffix.lower() == ".md" and path.is_file():
                out.append(path)
    return sorted(out)


def check_active_markdown_links(root: Path, errors: list[str]) -> None:
    candidates = _iter_active_markdown_files(root)

    for path in candidates:
        rel = path.relative_to(root).as_posix()
        text = read_utf8(path, errors, rel)
        if text is None:
            continue
        in_fence = False
        for lineno, line in enumerate(text.splitlines(), 1):
            if line.strip().startswith("```"):
                in_fence = not in_fence
                continue
            if in_fence:
                continue
            for match in _MD_LINK_RE.finditer(line):
                target = match.group(1).strip().split()[0]
                if target.startswith(
                    ("http://", "https://", "mailto:", "#", "file://", "<")
                ):
                    continue
                path_part = target.split("#", 1)[0]
                if not path_part:
                    continue
                if not (path.parent / path_part).resolve().exists():
                    errors.append(
                        f"{rel}:{lineno}: broken relative markdown link {target!r}"
                    )


def validate_repo(
    root: Path,
    *,
    include_domain_contracts: bool = True,
) -> list[str]:
    errors: list[str] = []
    check_root_instructions(root, errors)
    check_markdown_allowlist(root, errors)
    check_source_trees(root, errors)
    check_static_assets(root, errors)
    check_active_markdown_links(root, errors)
    if include_domain_contracts:
        check_domain_contracts(errors)
    return errors


def main() -> int:
    errors = validate_repo(repo_root())
    if errors:
        for item in errors:
            print(item)
        print(f"FAIL: architecture check ({len(errors)} error(s))")
        return 1
    print("PASS: architecture check")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
