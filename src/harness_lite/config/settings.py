"""5-layer configuration precedence: defaults < user < project < env < CLI."""

from __future__ import annotations

import hashlib
import os
import tomllib
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field

from harness_lite.domain.errors import ConfigurationError
from harness_lite.domain.models import PermissionMode, PermissionScope


class ModelOverride(BaseModel):
    context_window: int | None = None
    input_price_per_1m: float | None = None
    output_price_per_1m: float | None = None


class CompactionSettings(BaseModel):
    enabled: bool = True
    prepare_threshold_remaining_pct: float = 40.0   # 40%..25% -> async prepare
    compact_threshold_remaining_pct: float = 25.0   # 25%..15% -> selective compact
    aggressive_threshold_remaining_pct: float = 15.0  # <15% -> sync aggressive pre-LLM
    keep_recent_turns: int = 6
    aggressive_keep_recent_turns: int = 2


class SubagentSettings(BaseModel):
    max_concurrent: int = 4
    max_depth: int = 3
    use_git_worktrees: bool = True


class QueueSettings(BaseModel):
    backend: str = "sqlite"  # sqlite | redis | memory | custom:mod:Class
    redis_url: str = "redis://localhost:6379/0"
    lease_ms: int = 30_000
    max_attempts: int = 5


class HookConfig(BaseModel):
    event: Literal["PreToolUse", "PostToolUse", "SubagentStart", "SubagentStop", "OnCompaction"]
    command: str
    tool_pattern: str = "*"
    timeout_s: float = 15.0


class HarnessSettings(BaseModel):
    harness_home: Path
    workspace_root: Path
    workspace_id: str
    in_memory: bool = False

    provider: str | None = None
    model: str | None = None
    base_url: str | None = None
    models_config: Path | None = None
    mcp_config: Path | None = None

    timeout_s: float | None = None  # Default unlimited
    sandbox: Literal["none", "docker", "microvm"] = "none"
    microvm_provider: Literal["firecracker", "e2b", "custom"] = "firecracker"
    microvm_custom_command: str | None = None
    diff_viewer: Literal["auto", "vimdiff", "inline"] = "auto"

    permissions: PermissionScope = Field(
        default_factory=lambda: PermissionScope(mode=PermissionMode.AUTO_EDIT)
    )
    compaction: CompactionSettings = Field(default_factory=CompactionSettings)
    subagents: SubagentSettings = Field(default_factory=SubagentSettings)
    queue: QueueSettings = Field(default_factory=QueueSettings)
    model_overrides: dict[str, ModelOverride] = Field(default_factory=dict)
    hooks: list[HookConfig] = Field(default_factory=list)
    tool_output_max_chars: int = 24_000
    tool_output_max_lines: int = 400
    strict_durability: bool = False
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"

    @property
    def sessions_dir(self) -> Path:
        return self.harness_home / "sessions"

    @property
    def sqlite_db_path(self) -> str:
        if self.in_memory:
            return ":memory:"
        return str(self.sessions_dir / "index.db")

    @property
    def global_memory_db_path(self) -> str:
        if self.in_memory:
            return ":memory:"
        return str(self.harness_home / "global_memory.db")


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    merged = dict(base)
    for k, v in override.items():
        if isinstance(v, dict) and isinstance(merged.get(k), dict):
            merged[k] = _deep_merge(merged[k], v)
        else:
            merged[k] = v
    return merged


def _read_toml(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    try:
        return tomllib.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise ConfigurationError(f"Invalid TOML in {path}: {exc}") from exc


def compute_workspace_id(workspace_root: Path) -> str:
    canonical = str(workspace_root.resolve()).lower()
    return f"ws_{hashlib.sha256(canonical.encode('utf-8')).hexdigest()[:16]}"


def load_settings(
    *,
    workspace_root: Path | None = None,
    cli_overrides: dict[str, Any] | None = None,
    env: dict[str, str] | None = None,
) -> HarnessSettings:
    """Resolve configuration using strict 5-layer precedence:
    1. Built-in defaults
    2. User config (~/.harness-lite/config.toml or $HARNESS_HOME/config.toml)
    3. Project config (<workspace>/.harness-lite/config.toml)
    4. Environment variables
    5. CLI flags
    """
    environ = env if env is not None else dict(os.environ)
    ws_root = (workspace_root or Path.cwd()).resolve()
    home_override = environ.get("HARNESS_HOME")
    harness_home = Path(home_override).expanduser().resolve() if home_override else (Path.home() / ".harness-lite")

    # 1. Defaults
    raw: dict[str, Any] = {
        "harness_home": harness_home,
        "workspace_root": ws_root,
        "workspace_id": compute_workspace_id(ws_root),
        "in_memory": False,
        "sandbox": "none",
        "diff_viewer": "auto",
        "permissions": {"mode": PermissionMode.AUTO_EDIT.value},
    }

    # 2. User config
    user_toml = _read_toml(harness_home / "config.toml")
    raw = _deep_merge(raw, user_toml)

    # 3. Project config
    project_toml = _read_toml(ws_root / ".harness-lite" / "config.toml")
    raw = _deep_merge(raw, project_toml)

    # 4. Environment variables
    env_map: dict[str, Any] = {}
    if environ.get("HARNESS_PROVIDER"):
        env_map["provider"] = environ["HARNESS_PROVIDER"]
    if environ.get("HARNESS_MODEL"):
        env_map["model"] = environ["HARNESS_MODEL"]
    if environ.get("HARNESS_BASE_URL"):
        env_map["base_url"] = environ["HARNESS_BASE_URL"]
    if environ.get("HARNESS_TIMEOUT"):
        tval = environ["HARNESS_TIMEOUT"].strip().lower()
        if tval in ("none", "infinite", "inf", "0"):
            env_map["timeout_s"] = None
        else:
            try:
                env_map["timeout_s"] = float(tval)
            except ValueError as exc:
                raise ConfigurationError(f"Invalid HARNESS_TIMEOUT value: {tval!r}") from exc
    if environ.get("HARNESS_SANDBOX"):
        env_map["sandbox"] = environ["HARNESS_SANDBOX"]
    if environ.get("HARNESS_PERMISSION_MODE"):
        env_map.setdefault("permissions", {})["mode"] = environ["HARNESS_PERMISSION_MODE"]
    if environ.get("HARNESS_DIFF_VIEWER"):
        env_map["diff_viewer"] = environ["HARNESS_DIFF_VIEWER"]
    if environ.get("HARNESS_QUEUE_BACKEND"):
        env_map.setdefault("queue", {})["backend"] = environ["HARNESS_QUEUE_BACKEND"]
    if environ.get("HARNESS_REDIS_URL"):
        env_map.setdefault("queue", {})["redis_url"] = environ["HARNESS_REDIS_URL"]
    if environ.get("HARNESS_LOG_LEVEL"):
        env_map["log_level"] = environ["HARNESS_LOG_LEVEL"].strip().upper()
    raw = _deep_merge(raw, env_map)

    # 5. CLI overrides (only apply non-None keys so unset flags don't clobber env/config)
    if cli_overrides:
        cleaned = {k: v for k, v in cli_overrides.items() if v is not None}
        if "permission_mode" in cleaned:
            mode_val = cleaned.pop("permission_mode")
            cleaned.setdefault("permissions", {})["mode"] = mode_val
        raw = _deep_merge(raw, cleaned)

    # Enforce memory queue backend automatically when --in-memory is enabled unless explicitly overridden
    if raw.get("in_memory") and raw.get("queue", {}).get("backend", "sqlite") == "sqlite":
        raw.setdefault("queue", {})["backend"] = "memory"

    try:
        return HarnessSettings.model_validate(raw)
    except Exception as exc:
        raise ConfigurationError(f"Invalid configuration: {exc}") from exc
