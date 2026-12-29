"""Symlink-safe workspace & worktree path boundary validation (Windows + POSIX)."""

from __future__ import annotations

import os
from pathlib import Path

from harness_lite.domain.errors import PathBoundaryError


def _is_within(candidate: Path, root: Path) -> bool:
    """Case-safe containment check supporting Windows drive letters and POSIX paths."""
    cand_norm = os.path.normcase(os.path.abspath(str(candidate)))
    root_norm = os.path.normcase(os.path.abspath(str(root)))
    try:
        return os.path.commonpath([cand_norm, root_norm]) == root_norm
    except ValueError:
        # Different drives on Windows (e.g. C:\ vs D:\)
        return False


def resolve_safe_path(
    target: str | Path,
    working_directory: Path,
    *,
    extra_allowed_dirs: list[Path] | None = None,
) -> Path:
    """Resolve `target` relative to `working_directory` and reject traversal or symlink escapes.

    Checks BOTH the final resolved path AND every symlinked ancestor along the path so that
    writing to a nonexistent file beneath a symlink pointing outside the workspace is blocked.
    """
    base = working_directory.resolve()
    allowed_roots = [base]
    for extra in extra_allowed_dirs or []:
        allowed_roots.append(Path(extra).expanduser().resolve())

    target_str = str(target)
    if "\x00" in target_str:
        raise PathBoundaryError("Null byte detected in path argument")

    raw_target = Path(target_str)
    joined = raw_target if raw_target.is_absolute() else (base / raw_target)

    # Resolve symlinks even if the leaf file does not exist yet
    resolved = joined.resolve(strict=False)

    if any(_is_within(resolved, root) for root in allowed_roots):
        return resolved

    raise PathBoundaryError(
        f"Path {str(target)!r} resolves to {str(resolved)!r}, which escapes allowed boundary "
        f"{str(base)!r}"
    )
