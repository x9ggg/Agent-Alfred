#!/usr/bin/env python3
"""Deterministic size-balanced pytest shard runner for CI."""

from __future__ import annotations

import argparse
import subprocess
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path

DEFAULT_TEST_DIR = Path("src/agent_alfred/evals/deterministic")


def repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def parse_shard_spec(spec: str) -> tuple[int, int]:
    """Parse a 1-indexed 'INDEX/TOTAL' shard specification."""
    parts = spec.split("/")
    if len(parts) != 2 or not parts[0].isdigit() or not parts[1].isdigit():
        raise ValueError(f"invalid shard specification {spec!r}; expected INDEX/TOTAL")
    index, total = int(parts[0]), int(parts[1])
    if total < 1 or not 1 <= index <= total:
        raise ValueError(
            f"shard index/total out of range in {spec!r}; require 1 <= INDEX <= TOTAL"
        )
    return index, total


def discover_test_files(test_dir: Path) -> list[Path]:
    """Return sorted deterministic test files directly under test_dir."""
    if not test_dir.is_dir():
        raise FileNotFoundError(f"test directory does not exist: {test_dir}")
    return sorted(
        (path for path in test_dir.glob("test_*.py") if path.is_file()),
        key=lambda path: path.as_posix(),
    )


def partition_files(
    files: Sequence[Path],
    total: int,
    *,
    sizes: Mapping[Path, int] | None = None,
) -> list[list[Path]]:
    """Greedily balance files across total buckets by descending byte size."""
    if total < 1:
        raise ValueError(f"total shards must be >= 1, got {total}")

    weighted = [
        (
            sizes[path] if sizes is not None else path.stat().st_size,
            path.as_posix(),
            path,
        )
        for path in files
    ]
    weighted.sort(key=lambda item: (-item[0], item[1]))

    buckets: list[list[Path]] = [[] for _ in range(total)]
    totals = [0] * total
    for size, _, path in weighted:
        target = min(
            range(total), key=lambda idx: (totals[idx], len(buckets[idx]), idx)
        )
        buckets[target].append(path)
        totals[target] += size

    for bucket in buckets:
        bucket.sort(key=lambda path: path.as_posix())
    return buckets


def select_shard(
    files: Sequence[Path],
    index: int,
    total: int,
    *,
    sizes: Mapping[Path, int] | None = None,
) -> list[Path]:
    """Return the sorted test files assigned to 1-indexed shard INDEX/TOTAL."""
    if total < 1 or not 1 <= index <= total:
        raise ValueError(f"invalid shard {index}/{total}")
    return partition_files(files, total, sizes=sizes)[index - 1]


def _format_path(path: Path, root: Path) -> str:
    try:
        return path.resolve().relative_to(root.resolve()).as_posix()
    except ValueError:
        return path.as_posix()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run a deterministic size-balanced shard of pytest files."
    )
    parser.add_argument(
        "--shard",
        required=True,
        help="1-indexed shard selector in INDEX/TOTAL form (e.g. 1/6)",
    )
    parser.add_argument(
        "--test-dir",
        type=Path,
        default=None,
        help="Directory containing test_*.py files (default: repo deterministic suite)",
    )
    parser.add_argument(
        "--list-only",
        action="store_true",
        help="Print assigned test paths and exit without invoking pytest",
    )
    args, extra = parser.parse_known_args(argv)
    if extra and extra[0] == "--":
        extra = extra[1:]

    try:
        index, total = parse_shard_spec(args.shard)
    except ValueError as exc:
        parser.error(str(exc))

    root = repo_root()
    test_dir = (
        args.test_dir
        if args.test_dir is not None
        else root / DEFAULT_TEST_DIR
    )
    files = discover_test_files(test_dir)
    selected = select_shard(files, index, total)
    rel_paths = [_format_path(path, root) for path in selected]

    if args.list_only:
        for rel in rel_paths:
            print(rel)
        return 0

    if not rel_paths:
        print(
            f"ci_pytest_shard: shard {index}/{total} has no test files to run",
            file=sys.stderr,
        )
        return 0

    cmd = [sys.executable, "-m", "pytest", *extra, *rel_paths]
    cwd = root if args.test_dir is None else None
    completed = subprocess.run(cmd, cwd=cwd, check=False)
    return completed.returncode


if __name__ == "__main__":
    raise SystemExit(main())
