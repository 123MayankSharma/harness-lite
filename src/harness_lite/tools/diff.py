"""Unified diff generation and read-only vimdiff preview with guaranteed temp-file cleanup."""

from __future__ import annotations

import difflib
import os
import shutil
import subprocess
import tempfile
from pathlib import Path


def compute_unified_diff(filename: str, old_text: str, new_text: str, *, context_lines: int = 3) -> str:
    old_lines = old_text.splitlines(keepends=True)
    new_lines = new_text.splitlines(keepends=True)
    diff = difflib.unified_diff(
        old_lines,
        new_lines,
        fromfile=f"a/{filename}",
        tofile=f"b/{filename}",
        n=context_lines,
    )
    return "".join(diff)


def find_vimdiff_command() -> list[str] | None:
    if shutil.which("vimdiff"):
        return ["vimdiff", "-R"]
    if shutil.which("nvim"):
        return ["nvim", "-d", "-R"]
    if shutil.which("vim"):
        return ["vim", "-d", "-R"]
    return None


def launch_vimdiff_readonly(old_text: str, new_text: str, filename: str) -> tuple[bool, str]:
    """Launch read-only side-by-side vimdiff with guaranteed temporary file cleanup."""
    cmd = find_vimdiff_command()
    if cmd is None:
        return False, "vim/nvim/vimdiff not found on PATH; falling back to inline diff."

    suffix = Path(filename).suffix or ".txt"
    tmp_dir = Path(tempfile.mkdtemp(prefix="harness_diff_"))
    old_file = tmp_dir / f"before{suffix}"
    new_file = tmp_dir / f"after{suffix}"
    try:
        old_file.write_text(old_text, encoding="utf-8")
        new_file.write_text(new_text, encoding="utf-8")
        res = subprocess.run([*cmd, str(old_file), str(new_file)], check=False)
        if res.returncode != 0:
            return False, f"{cmd[0]} exited with status {res.returncode}; using inline diff."
        return True, ""
    except OSError as exc:
        return False, f"Failed to launch {cmd[0]}: {exc}; falling back to inline diff."
    finally:
        for p in (old_file, new_file):
            try:
                if p.exists():
                    os.unlink(p)
            except OSError:
                pass
        try:
            tmp_dir.rmdir()
        except OSError:
            pass
