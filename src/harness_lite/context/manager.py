"""ContextManager: 6-slot token budget allocator integrating MemoryRetriever + IncrementalCompactor."""

from __future__ import annotations

from typing import Any

from harness_lite.config.agents_md import AgentsMdLoader
from harness_lite.config.settings import CompactionSettings
from harness_lite.context.compactor import (
    CompactionResult,
    CompactionTier,
    IncrementalCompactor,
    estimate_messages_tokens,
    estimate_text_tokens,
)
from harness_lite.domain.models import CheckpointRecord, LandmarkLedger
from harness_lite.memory.manager import MemoryManager
from harness_lite.memory.retriever import MemoryQuery, MemoryRetriever
from harness_lite.runtime.agent_runtime import IsolatedAgentContext, PreparedContext
from harness_lite.runtime.providers.base import CanonicalMessage, SystemBlock, ToolCallIntent


class ContextManager:
    """Assembles bounded prompts per LLM call and triggers 4-tier incremental compaction."""

    def __init__(
        self,
        *,
        workspace_id: str,
        compactor: IncrementalCompactor,
        memory_manager: MemoryManager | None = None,
        agents_md: AgentsMdLoader | None = None,
        compaction_settings: CompactionSettings | None = None,
        base_system_prompt: str | None = None,
    ) -> None:
        self._workspace_id = workspace_id
        self._compactor = compactor
        self._memory = memory_manager
        self._agents_md = agents_md
        self._settings = compaction_settings or CompactionSettings()
        self._base_prompt = base_system_prompt or (
            "You are harness-lite, an autonomous coding agent running inside a checkpointed, "
            "permission-gated terminal harness. Use tools deliberately, respect approvals, "
            "and ask the user when requirements are ambiguous."
        )
        self._cached_agents_md: str | None = None

    def _get_base_agents_md(self) -> str:
        if self._cached_agents_md is None:
            self._cached_agents_md = (
                self._agents_md.load_base_instructions() if self._agents_md is not None else ""
            )
        return self._cached_agents_md

    def compute_usable_window(self, total_context_window: int) -> int:
        reserved_output = min(16_384, max(512, int(total_context_window * 0.15)))
        return max(1024, total_context_window - reserved_output)

    async def prepare_context(
        self,
        *,
        ctx: IsolatedAgentContext,
        checkpoint: CheckpointRecord,
        messages: list[dict[str, Any]],
        tool_schemas: list[Any] | None = None,
        skip_memory: bool = False,
        force_aggressive: bool = False,
    ) -> PreparedContext:
        """Assemble all 6 context slots and run Tier 2/Tier 3 compaction before LLM invocation."""
        import json

        usable_window = self.compute_usable_window(ctx.context_window_tokens)

        # Slot 1: Pinned cacheable system prompt + hierarchical AGENTS.md
        system_blocks: list[SystemBlock] = [SystemBlock(text=self._base_prompt, cacheable=True)]
        agents_md_text = self._get_base_agents_md()
        if agents_md_text:
            system_blocks.append(SystemBlock(text=agents_md_text, cacheable=True))

        # Slot 2: Active tool schemas token footprint (previously uncounted!)
        tool_tokens = 0
        if tool_schemas:
            raw_tools = json.dumps(
                [t.model_dump() if hasattr(t, "model_dump") else t for t in tool_schemas],
                separators=(",", ":"),
                default=str,
            )
            tool_tokens = estimate_text_tokens(raw_tools)

        ledger = checkpoint.compaction_state
        active_messages = list(messages)
        sys_tokens = sum(estimate_text_tokens(b.text) for b in system_blocks)
        ledger_tokens = (
            estimate_text_tokens(IncrementalCompactor.render_ledger_for_prompt(ledger))
            if ledger is not None
            else 0
        )
        msg_tokens = estimate_messages_tokens(active_messages)
        core_used = sys_tokens + tool_tokens + ledger_tokens + msg_tokens

        # Slot 3: Targeted Memory slice — strictly bounded against REAL remaining headroom
        memory_text = ""
        if self._memory is not None and not skip_memory and not force_aggressive:
            remaining_after_core = usable_window - core_used
            if remaining_after_core >= 600:
                mem_budget = min(1_200, int(remaining_after_core * 0.25), int(usable_window * 0.08))
                if mem_budget >= 160:
                    task_text, touched_files, active_errors = self._extract_query_signals(messages)
                    retrieved = await self._memory.retrieve(
                        MemoryQuery(
                            session_id=ctx.session_id,
                            workspace_id=self._workspace_id,
                            agent_id=ctx.agent_id,
                            task_text=task_text,
                            touched_files=touched_files,
                            active_errors=active_errors,
                            token_budget=mem_budget,
                        )
                    )
                    memory_text = MemoryRetriever.format_for_prompt(retrieved[:4])

        total_used = core_used + estimate_text_tokens(memory_text)

        # Evaluate 4-tier incremental compaction threshold BEFORE issuing the LLM call
        if force_aggressive:
            memory_text = ""
            res = await self._compactor.compact(
                session_id=ctx.session_id,
                agent_id=ctx.agent_id,
                messages=active_messages,
                existing_ledger=ledger,
                tier=CompactionTier.AGGRESSIVE,
                checkpoint_id=checkpoint.checkpoint_id,
            )
            if res.compacted:
                active_messages = res.remaining_messages
                ledger = res.ledger
                messages[:] = active_messages
        elif self._settings.enabled:
            tier, _rem_pct = self._compactor.classify_tier(
                used_tokens=total_used, usable_window=usable_window
            )
            if tier == CompactionTier.PREPARING:
                # Tier 1 (40%..25% remaining): start non-blocking background preparation
                self._compactor.start_background_prepare(
                    session_id=ctx.session_id,
                    agent_id=ctx.agent_id,
                    messages=active_messages,
                    existing_ledger=ledger,
                )
            elif tier in (CompactionTier.COMPACTING, CompactionTier.AGGRESSIVE):
                # Tier 2 (25%..15%) selective OR Tier 3 (<15%) aggressive pre-LLM barrier
                if tier == CompactionTier.AGGRESSIVE:
                    # Trim optional memory slice in aggressive mode to protect active conversation
                    memory_text = ""
                res = await self._compactor.compact(
                    session_id=ctx.session_id,
                    agent_id=ctx.agent_id,
                    messages=active_messages,
                    existing_ledger=ledger,
                    tier=tier,
                    checkpoint_id=checkpoint.checkpoint_id,
                )
                if res.compacted:
                    active_messages = res.remaining_messages
                    ledger = res.ledger
                    # Mutate caller's working message list in-place so checkpoint reflects compacted window
                    messages[:] = active_messages

        if memory_text:
            system_blocks.append(SystemBlock(text=memory_text, cacheable=False))
        if ledger is not None:
            system_blocks.append(
                SystemBlock(
                    text=IncrementalCompactor.render_ledger_for_prompt(ledger),
                    cacheable=False,
                )
            )

        canonical = self._to_canonical(active_messages)
        final_tokens = (
            sum(estimate_text_tokens(b.text) for b in system_blocks)
            + tool_tokens
            + estimate_messages_tokens(active_messages)
        )
        return PreparedContext(
            system_blocks=system_blocks,
            messages=canonical,
            token_estimate=final_tokens,
            compaction_state=ledger,
        )

    async def maybe_background_prepare(
        self,
        *,
        ctx: IsolatedAgentContext,
        messages: list[dict[str, Any]],
        token_estimate: int,
    ) -> None:
        """Post-LLM hook: kick off Tier 1 background draft preparation when remaining drops into 40%..25%."""
        if not self._settings.enabled:
            return
        usable_window = self.compute_usable_window(ctx.context_window_tokens)
        est = max(token_estimate, estimate_messages_tokens(messages))
        tier, _ = self._compactor.classify_tier(used_tokens=est, usable_window=usable_window)
        if tier == CompactionTier.PREPARING:
            self._compactor.start_background_prepare(
                session_id=ctx.session_id,
                agent_id=ctx.agent_id,
                messages=messages,
            )

    async def manual_compact(
        self,
        *,
        session_id: str,
        agent_id: str,
        messages: list[dict[str, Any]],
        existing_ledger: LandmarkLedger | None,
        checkpoint_id: str | None = None,
    ) -> CompactionResult:
        """Manual `/compact` invocation."""
        return await self._compactor.compact(
            session_id=session_id,
            agent_id=agent_id,
            messages=messages,
            existing_ledger=existing_ledger,
            tier=CompactionTier.COMPACTING,
            checkpoint_id=checkpoint_id,
            manual=True,
        )

    @staticmethod
    def _extract_query_signals(
        messages: list[dict[str, Any]],
    ) -> tuple[str, list[str], list[str]]:
        task_parts: list[str] = []
        touched_files: list[str] = []
        active_errors: list[str] = []
        for m in messages[-8:]:
            role = m.get("role")
            if role == "user" and m.get("content"):
                task_parts.append(str(m["content"])[:400])
            elif role == "assistant":
                for tc in m.get("tool_calls") or []:
                    args = tc.get("arguments") or {}
                    for k in ("path", "file_path"):
                        if isinstance(args.get(k), str):
                            touched_files.append(args[k])
            elif role == "tool" and m.get("is_error") and m.get("content"):
                active_errors.append(str(m["content"])[:200])
        return " ".join(task_parts), list(dict.fromkeys(touched_files)), active_errors

    @staticmethod
    def _to_canonical(messages: list[dict[str, Any]]) -> list[CanonicalMessage]:
        out: list[CanonicalMessage] = []
        for m in messages:
            role = m.get("role", "user")
            if role == "assistant":
                tcs = [ToolCallIntent.model_validate(tc) for tc in (m.get("tool_calls") or [])]
                out.append(
                    CanonicalMessage(
                        role="assistant",
                        content=str(m.get("content", "")),
                        reasoning=str(m.get("reasoning", "")),
                        tool_calls=tcs,
                    )
                )
            elif role == "tool":
                out.append(
                    CanonicalMessage(
                        role="tool",
                        content=str(m.get("content", "")),
                        tool_call_id=m.get("tool_call_id"),
                        tool_name=m.get("tool_name"),
                        tool_output_id=m.get("tool_output_id"),
                        is_error=bool(m.get("is_error", False)),
                    )
                )
            else:
                out.append(CanonicalMessage(role="user", content=str(m.get("content", ""))))
        return out
