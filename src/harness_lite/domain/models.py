"""Core domain models for agents, checkpoints, permissions, tools, memory, and worktrees."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from harness_lite.domain.events import new_id
from harness_lite.domain.states import AgentState, CheckpointPhase


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def utc_now_iso() -> str:
    return utc_now().isoformat()


def canonical_json(data: Any) -> str:
    """Serialize any JSON-compatible value into deterministic, canonical UTF-8 JSON."""
    return json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)


def sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def deterministic_request_id(namespace: str, *parts: Any) -> str:
    """Derive an idempotent request_id from stable domain identifiers."""
    joined = "|".join([namespace, *(str(p) for p in parts)])
    return f"req_{sha256_hex(joined)[:24]}"


class PricingStatus(str, Enum):
    PRICED = "priced"
    FREE = "free"
    UNKNOWN = "unknown"


class ContextWindowProvenance(str, Enum):
    REPORTED = "reported"
    CONFIGURED = "configured"
    FALLBACK = "fallback"


class PermissionMode(str, Enum):
    STRICT = "strict"        # Sane default: ask approval for all commands
    ASK = "ask"              # Auto-allow read-only tools & ask_user; ask on writes/shell/MCP
    AUTO_EDIT = "auto-edit"  # Auto-allow file writes/edits; ask on shell/MCP
    FULL_AUTO = "full-auto"  # Auto-allow everything except boundary & explicit deny rules


class PolicyDecision(str, Enum):
    ALLOW = "ALLOW"
    DENY = "DENY"
    ASK = "ASK"


class PermissionScope(BaseModel):
    mode: PermissionMode = PermissionMode.STRICT
    allowed_tools: list[str] | None = None      # None = all tools in registry
    denied_tools: list[str] = Field(default_factory=list)
    allow_rules: list[str] = Field(default_factory=list)  # e.g. "read_file", "shell(pytest*)"
    deny_rules: list[str] = Field(default_factory=list)   # Always wins, even in full-auto
    extra_allowed_dirs: list[str] = Field(default_factory=list)


class ToolCallBinding(BaseModel):
    """Immutable cryptographic binding of one exact tool call invocation."""

    model_config = ConfigDict(frozen=True)

    request_id: str
    session_id: str
    agent_id: str
    checkpoint_id: str
    tool_call_id: str
    tool_name: str
    arguments: dict[str, Any] = Field(default_factory=dict)
    args_sha256: str = ""
    working_directory: str

    @model_validator(mode="after")
    def _compute_args_hash(self) -> ToolCallBinding:
        computed = sha256_hex(canonical_json(self.arguments))
        if not self.args_sha256:
            object.__setattr__(self, "args_sha256", computed)
        elif self.args_sha256 != computed:
            raise ValueError("args_sha256 does not match canonical JSON of arguments")
        return self

    def binding_fingerprint(self) -> str:
        raw = "|".join(
            [
                self.session_id,
                self.agent_id,
                self.checkpoint_id,
                self.request_id,
                self.tool_name,
                self.args_sha256,
                self.working_directory,
            ]
        )
        return sha256_hex(raw)


class ApprovalReceipt(BaseModel):
    """Single-use approval receipt bound strictly to one ToolCallBinding."""

    model_config = ConfigDict(frozen=True)

    pending_request_id: str
    tool_execution_id: str
    request_id: str
    binding_fingerprint: str
    approver: str = "user"
    approved_at: str = Field(default_factory=utc_now_iso)


class TokenUsage(BaseModel):
    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0
    cost_usd: float | None = None
    pricing_status: PricingStatus = PricingStatus.UNKNOWN


def session_name_from_prompt(prompt: str, *, max_chars: int = 60) -> str | None:
    text = " ".join(prompt.split())
    if len(text) > max_chars:
        text = text[: max_chars - 1].rstrip() + "…"
    return text or None


class SessionRecord(BaseModel):
    session_id: str = Field(default_factory=lambda: new_id("sess"))
    name: str | None = None
    workspace_root: str
    workspace_id: str
    status: Literal["ACTIVE", "COMPLETED", "CANCELLED", "FAILED"] = "ACTIVE"
    permission_mode: PermissionMode = PermissionMode.STRICT
    sandbox_backend: str = "none"
    default_model_ref: str = "unconfigured"
    metadata: dict[str, Any] = Field(default_factory=dict)
    created_at: str = Field(default_factory=utc_now_iso)
    updated_at: str = Field(default_factory=utc_now_iso)


class AgentRecord(BaseModel):
    agent_id: str = Field(default_factory=lambda: new_id("ag"))
    session_id: str
    parent_agent_id: str | None = None
    name: str = "root"
    profile: str = "root"
    state: AgentState = AgentState.CREATED
    version: int = 1
    depth: int = 0
    active_execution_id: str | None = None
    last_checkpoint_id: str | None = None
    model_ref: str
    context_window: int = 128_000
    working_directory: str
    worktree_id: str | None = None
    tool_permissions: PermissionScope = Field(default_factory=PermissionScope)
    step_index: int = 0
    turn_count: int = 0
    tool_call_count: int = 0
    total_input_tokens: int = 0
    total_output_tokens: int = 0
    total_cost_usd: float | None = None
    pricing_status: PricingStatus = PricingStatus.UNKNOWN
    error_code: str | None = None
    error_message: str | None = None
    created_at: str = Field(default_factory=utc_now_iso)
    updated_at: str = Field(default_factory=utc_now_iso)


class SubagentSpec(BaseModel):
    subagent_id: str = Field(default_factory=lambda: new_id("ag"))
    parent_agent_id: str
    session_id: str
    name: str
    profile: str = "coder"
    context_window: int = 128_000
    conversation_history_ref: str = ""
    tool_permissions: PermissionScope = Field(default_factory=PermissionScope)
    execution_state: AgentState = AgentState.CREATED
    working_directory: str
    checkpoint_id: str | None = None
    worktree_id: str | None = None
    depth: int = 1
    mode: Literal["sync", "async"] = "sync"


class ToolOutputStatus(str, Enum):
    OK = "OK"
    ERROR = "ERROR"
    DENIED = "DENIED"
    CANCELLED = "CANCELLED"
    INTERRUPTED_UNKNOWN = "INTERRUPTED_UNKNOWN"


class ToolOutputRecord(BaseModel):
    tool_output_id: str = Field(default_factory=lambda: new_id("tout"))
    session_id: str
    agent_id: str
    tool_name: str
    status: ToolOutputStatus = ToolOutputStatus.OK
    exit_code: int | None = None
    content_type: str = "text/plain"
    summary_text: str
    raw_output: str | None = None
    artifact_path: str | None = None
    output_sha256: str = ""
    byte_size: int = 0
    line_count: int = 0
    truncated: bool = False
    duration_ms: int = 0
    created_at: str = Field(default_factory=utc_now_iso)

    @model_validator(mode="after")
    def _populate_metrics(self) -> ToolOutputRecord:
        text = self.raw_output if self.raw_output is not None else self.summary_text
        if not self.output_sha256:
            self.output_sha256 = sha256_hex(text)
        if self.byte_size == 0 and text:
            self.byte_size = len(text.encode("utf-8"))
        if self.line_count == 0 and text:
            self.line_count = text.count("\n") + 1
        return self


class ToolExecutionStatus(str, Enum):
    PENDING_APPROVAL = "PENDING_APPROVAL"
    APPROVED = "APPROVED"
    DENIED = "DENIED"
    EXECUTING = "EXECUTING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    INTERRUPTED_UNKNOWN = "INTERRUPTED_UNKNOWN"


class ToolExecutionRecord(BaseModel):
    tool_execution_id: str = Field(default_factory=lambda: new_id("texec"))
    request_id: str
    session_id: str
    agent_id: str
    checkpoint_id: str
    execution_id: str | None = None
    tool_call_id: str
    tool_name: str
    arguments: dict[str, Any] = Field(default_factory=dict)
    args_sha256: str = ""
    working_directory: str
    policy_decision: PolicyDecision = PolicyDecision.ASK
    status: ToolExecutionStatus = ToolExecutionStatus.PENDING_APPROVAL
    tool_output_id: str | None = None
    diff_preview: str | None = None
    created_at: str = Field(default_factory=utc_now_iso)
    updated_at: str = Field(default_factory=utc_now_iso)

    @model_validator(mode="after")
    def _ensure_hash(self) -> ToolExecutionRecord:
        if not self.args_sha256:
            self.args_sha256 = sha256_hex(canonical_json(self.arguments))
        return self


class PendingRequestType(str, Enum):
    TOOL_APPROVAL = "TOOL_APPROVAL"
    USER_INPUT = "USER_INPUT"
    TIMEOUT_EXTEND = "TIMEOUT_EXTEND"
    CRASH_RECOVERY = "CRASH_RECOVERY"


class PendingRequestStatus(str, Enum):
    PENDING = "PENDING"
    APPROVED = "APPROVED"
    DENIED = "DENIED"
    ANSWERED = "ANSWERED"
    CANCELLED = "CANCELLED"
    EXPIRED = "EXPIRED"


class PendingRequestRecord(BaseModel):
    pending_request_id: str = Field(default_factory=lambda: new_id("preq"))
    request_id: str
    session_id: str
    agent_id: str
    checkpoint_id: str
    request_type: PendingRequestType
    tool_execution_id: str | None = None
    bound_tool_name: str | None = None
    bound_args_sha256: str | None = None
    bound_working_dir: str | None = None
    binding_fingerprint: str | None = None
    payload: dict[str, Any] = Field(default_factory=dict)
    status: PendingRequestStatus = PendingRequestStatus.PENDING
    resolution: dict[str, Any] | None = None
    resolved_by: str | None = None
    consumed_at: str | None = None
    created_at: str = Field(default_factory=utc_now_iso)
    resolved_at: str | None = None


class TaskSnapshot(BaseModel):
    title: str
    status: str = "in_progress"
    owner_agent_id: str | None = None
    notes: str = ""


class DecisionRecord(BaseModel):
    decision: str
    rationale: str = ""
    wal_lsn: int | None = None


class ModifiedFileRecord(BaseModel):
    path: str
    worktree_id: str | None = None
    change_summary: str = ""


class ToolResultPointer(BaseModel):
    tool_output_id: str
    tool_name: str
    key_finding: str


class ErrorRecord(BaseModel):
    signature: str
    root_cause: str = ""
    resolved: bool = False


class LandmarkRef(BaseModel):
    checkpoint_id: str | None = None
    wal_lsn: int
    event_type: str
    summary: str


class LandmarkLedger(BaseModel):
    """Structured compaction state preserving all 9 mandatory dimensions."""

    compacted_up_to_lsn: int = 0
    compacted_turn_count: int = 0
    original_objective: str = ""
    ongoing_tasks_and_subtasks: list[TaskSnapshot] = Field(default_factory=list)
    finalized_decisions: list[DecisionRecord] = Field(default_factory=list)
    modified_files: list[ModifiedFileRecord] = Field(default_factory=list)
    important_tool_results: list[ToolResultPointer] = Field(default_factory=list)
    encountered_errors: list[ErrorRecord] = Field(default_factory=list)
    unresolved_tasks_and_pending_questions: list[str] = Field(default_factory=list)
    important_constraints: list[str] = Field(default_factory=list)
    checkpoints_and_landmark_events: list[LandmarkRef] = Field(default_factory=list)
    degraded: bool = False
    summary_source: Literal["llm_structured", "deterministic_excerpt"] = "llm_structured"
    failure_reason: str | None = None


class CheckpointRecord(BaseModel):
    checkpoint_id: str = Field(default_factory=lambda: new_id("chk"))
    session_id: str
    agent_id: str
    step_index: int
    phase: CheckpointPhase
    agent_state: AgentState
    wal_lsn: int
    execution_id: str | None = None
    request_id: str
    # Messages carry only tool_output_id FKs + bounded summary text, never raw multi-MB blobs
    messages_ref: list[dict[str, Any]] = Field(default_factory=list)
    compaction_state: LandmarkLedger | None = None
    pending_tool_calls: list[dict[str, Any]] = Field(default_factory=list)
    remaining_timeout_s: float | None = None
    token_estimate: int = 0
    tool_output_ids: list[str] = Field(default_factory=list)
    created_at: str = Field(default_factory=utc_now_iso)


class MemoryTier(str, Enum):
    SHORT = "short"
    MEDIUM = "medium"
    LONG = "long"


class MemoryItem(BaseModel):
    memory_id: str = Field(default_factory=lambda: new_id("mem"))
    tier: MemoryTier
    scope_id: str
    category: str
    title: str
    content: str
    tags: list[str] = Field(default_factory=list)
    file_paths: list[str] = Field(default_factory=list)
    source_agent_id: str | None = None
    source_wal_lsn: int | None = None
    confidence: float = 1.0
    importance: float = 0.5
    access_count: int = 0
    is_landmark: bool = False
    superseded_by: str | None = None
    created_at: str = Field(default_factory=utc_now_iso)
    updated_at: str = Field(default_factory=utc_now_iso)
    last_accessed_at: str = Field(default_factory=utc_now_iso)


class WorktreeStatus(str, Enum):
    ACTIVE = "ACTIVE"
    READY_FOR_REVIEW = "READY_FOR_REVIEW"
    MERGED = "MERGED"
    DISCARDED = "DISCARDED"
    CONFLICT = "CONFLICT"
    CLEANED = "CLEANED"


class WorktreeRecord(BaseModel):
    worktree_id: str = Field(default_factory=lambda: new_id("wt"))
    session_id: str
    agent_id: str
    repo_root: str
    worktree_path: str
    branch_name: str
    base_commit_sha: str
    head_commit_sha: str | None = None
    status: WorktreeStatus = WorktreeStatus.ACTIVE
    diff_stats: dict[str, Any] = Field(default_factory=dict)
    created_at: str = Field(default_factory=utc_now_iso)
    updated_at: str = Field(default_factory=utc_now_iso)
