"""Hierarchical AGENTS.md discovery (user-global, workspace root, lazy scoped subdirs)."""

from __future__ import annotations

from pathlib import Path


class AgentsMdLoader:
    """Discovers and merges AGENTS.md files without duplicating already-loaded scopes."""

    def __init__(self, *, harness_home: Path, workspace_root: Path) -> None:
        self._harness_home = harness_home
        self._workspace_root = workspace_root.resolve()
        self._loaded_paths: set[Path] = set()
        self._scoped_sections: list[tuple[Path, str]] = []

    def load_base_instructions(self) -> str:
        """Load user-global (~/.harness-lite/AGENTS.md) and workspace-root AGENTS.md."""
        sections: list[str] = []
        for label, path in [
            ("User Global AGENTS.md", self._harness_home / "AGENTS.md"),
            ("Workspace AGENTS.md", self._workspace_root / "AGENTS.md"),
        ]:
            resolved = path.resolve()
            if resolved.exists() and resolved.is_file():
                text = resolved.read_text(encoding="utf-8", errors="replace").strip()
                if text:
                    self._loaded_paths.add(resolved)
                    sections.append(f"## {label} ({resolved})\n{text}")
        return "\n\n".join(sections)

    def maybe_load_for_file(self, target_file: Path) -> list[tuple[Path, str]]:
        """Lazily load any scoped <subdir>/AGENTS.md between workspace_root and target_file."""
        resolved = target_file.resolve()
        try:
            rel = resolved.relative_to(self._workspace_root)
        except ValueError:
            return []

        newly_loaded: list[tuple[Path, str]] = []
        cur = self._workspace_root
        # Walk subdirectories excluding workspace root itself (loaded in base)
        for part in rel.parts[:-1]:
            cur = cur / part
            candidate = (cur / "AGENTS.md").resolve()
            if candidate in self._loaded_paths:
                continue
            if candidate.exists() and candidate.is_file():
                text = candidate.read_text(encoding="utf-8", errors="replace").strip()
                self._loaded_paths.add(candidate)
                if text:
                    pair = (candidate, text)
                    self._scoped_sections.append(pair)
                    newly_loaded.append(pair)
        return newly_loaded

    @property
    def scoped_sections(self) -> list[tuple[Path, str]]:
        return list(self._scoped_sections)
