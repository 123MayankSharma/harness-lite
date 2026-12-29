# 08 — Context Management & Incremental Compaction

## 1. `ContextManager` & Token Budget Architecture

Every LLM turn is assembled deterministically by `ContextManager` from six explicit token-budgeted slots so prompt caching stays hot and context overflow is prevented proactively.

### 1.1 Context Window Budget Slots

```text
Total Model Context Window (W)  [Provenance: reported | configured | fallback]
┌─────────────────────────────────────────────────────────────────────────┐
│ Slot 1: Pinned System Prompt + Hierarchical AGENTS.md   (Cacheable)    │
│ Slot 2: Active Tool Definitions (Built-in + MCP)        (Cacheable)    │
├─────────────────────────────────────────────────────────────────────────┤
│ Slot 3: Targeted Memory Slice (from MemoryRetriever)    (<= 8-12% W)   │
│ Slot 4: LandmarkLedger + Compacted History Boundary     (Protected)    │
├─────────────────────────────────────────────────────────────────────────┤
│ Slot 5: Active Uncompacted Conversation Turns           (Dynamic)      │
│         (Tool outputs stored via tool_output_id refs)                  │
├─────────────────────────────────────────────────────────────────────────┤
│ Slot 6: Reserved Model Output & Reasoning Headroom      (min(16k, 15%W))│
└─────────────────────────────────────────────────────────────────────────┘
```

### 1.2 Remaining Context Calculation

Let:
- $W_{\text{usable}} = W - \text{reserved\_output\_tokens}$
- $T_{\text{used}} = \text{tokens}(\text{Slot 1} + \text{Slot 2} + \text{Slot 3} + \text{Slot 4} + \text{Slot 5})$
- $R = \frac{W_{\text{usable}} - T_{\text{used}}}{W_{\text{usable}}} \times 100\%$ (**Remaining Context Window %**)

Token estimation uses provider-reported `input_tokens` from the latest `MODEL_RESPONSE` as the exact calibration anchor, plus incremental local token counts (`tiktoken` / conservative char-ratio fallback) for newly added messages and tool results since the last call.

---

## 2. 4-Tier Incremental Compaction State Machine

Compaction operates incrementally based on **remaining context window percentage ($R$)** so the agent rarely hits a sudden latency cliff or `context_length_exceeded` error:

| Tier | Remaining Context ($R$) | Mode | Execution Behavior | Blocks LLM Call? |
|---|---|---|---|---|
| **Tier 0 (`IDLE`)** | **$R > 40\%$** *(e.g. 60%+ remaining)* | Do Nothing | Monitor token budget only; zero summarization overhead | No |
| **Tier 1 (`PREPARING`)** | **$40\% \ge R > 25\%$** | Background Summary Preparation | Spawn an async background task to draft structured summaries and extract landmarks from the oldest uncompacted turn slice (leaving active prompt untouched). Caches `PreparedCompactionDraft` keyed by `(agent_id, up_to_lsn)`. | **No** (async) |
| **Tier 2 (`COMPACTING`)** | **$25\% \ge R \ge 15\%$** | Selective Compaction | Apply ready `PreparedCompactionDraft` (or run selective compaction on older/low-relevance turns while keeping the most recent `keep_recent_turns`—default `6`—verbatim). Replaces bulky old tool results with concise summaries + `tool_output_id` pointers. Emits `CONTEXT_COMPACTED`. | Minimal / Near-instant if Tier 1 draft is ready |
| **Tier 3 (`AGGRESSIVE`)** | **$R < 15\%$** | Aggressive Pre-LLM Compaction | **Synchronously compacts before issuing the next LLM call.** Collapses all older turns except the minimal active tail (`keep_recent_turns = 2..3`), strips verbose older tool results down to `tool_output_id` + 1-line summaries, trims optional memory slice to critical landmarks only, and enforces $T_{\text{used}} \le 0.80 \cdot W_{\text{usable}}$ before calling the model. | **Yes** (safety barrier before LLM call) |

```mermaid
stateDiagram-v2
    [*] --> IDLE : R > 40% (60%+ healthy zone)
    IDLE --> PREPARING : R drops into 40%..25%
    PREPARING --> COMPACTING : R drops into 25%..15%
    PREPARING --> IDLE : Manual /compact freed budget
    COMPACTING --> IDLE : Compaction succeeded (R > 40%)
    COMPACTING --> PREPARING : Compaction freed to 40%..25%
    COMPACTING --> AGGRESSIVE : Single large tool output pushes R < 15%
    IDLE --> AGGRESSIVE : Huge tool output jumps straight to R < 15%
    PREPARING --> AGGRESSIVE : Huge tool output jumps straight to R < 15%
    AGGRESSIVE --> IDLE : Hard compaction restored R > 40%
    AGGRESSIVE --> PREPARING : Hard compaction restored R to 25%..40%
    AGGRESSIVE --> FAILED_OVERFLOW : Even pinned slots + LandmarkLedger exceed W
```

### Manual Compaction (`/compact`)
Users can trigger compaction explicitly at any time via `/compact`. It invokes the exact same non-destructive `IncrementalCompactor` pipeline, displays a live spinner + elapsed timer, respects `Ctrl+C` cleanly without swallowing interrupts, and emits `CONTEXT_COMPACTED` + `OnCompaction` lifecycle hooks.

---

## 3. Landmark-Preserving Structured Compaction (`LandmarkLedger`)

Compaction is **never blind prose truncation**. Every compaction pass merges old history into a strongly typed, validated `LandmarkLedger` schema that is injected into Slot 4 and persisted inside `checkpoints.compaction_state_json`:

```python
class LandmarkLedger(BaseModel):
    compacted_up_to_lsn: int
    compacted_turn_count: int

    # 9 Mandatory Preserved Dimensions
    original_objective: str
    ongoing_tasks_and_subtasks: list[TaskSnapshot]          # status, owner agent_id, notes
    finalized_decisions: list[DecisionRecord]               # decision, rationale, wal_lsn
    modified_files: list[ModifiedFileRecord]                # path, worktree_id, change_summary
    important_tool_results: list[ToolResultPointer]         # tool_output_id FK, tool_name, key_finding
    encountered_errors: list[ErrorRecord]                   # error signature, root_cause, resolved: bool
    unresolved_tasks_and_pending_questions: list[str]       # open blockers & unanswered questions
    important_constraints: list[str]                        # user/project invariants, tech requirements
    checkpoints_and_landmark_events: list[LandmarkRef]      # checkpoint_id, wal_lsn, event_type, summary

    # Honesty & Provenance Metadata
    degraded: bool = False
    summary_source: Literal["llm_structured", "deterministic_excerpt"] = "llm_structured"
    failure_reason: str | None = None
```

### Extraction & Verification Rules
1. **Deterministic Fact Harvesting First:** Before invoking the summarizer LLM, the compactor deterministically extracts ground-truth facts directly from SQLite (`modified_files` from `tool_executions`, `encountered_errors` from `tool_outputs(status='ERROR')`, `checkpoints_and_landmark_events` from `events(is_landmark=1)`, `unresolved_tasks` from `pending_requests` & `agents`). The summarizer LLM can **enrich** these fields, never silently erase them!
2. **Tool Result References, Not Re-Inlining:** Every important tool result preserves its `tool_output_id` so the agent can inspect the raw full output again on demand if needed without carrying 20,000 tokens of stale stdout forever.
3. **Non-Destructive History:** Compaction **never deletes** WAL records, SQLite `events`, or `tool_outputs`. It simply advances `compacted_up_to_lsn` in the agent's new checkpoint. Full history remains inspectable via `/agents <id>`.

---

## 4. Degraded-Summary Honesty & Overflow Safeguards

1. **Honest Fallback on Summarizer Failure:** If the summarization LLM call fails (network error, rate limit, malformed JSON, empty response):
   - Compaction falls back to a deterministic structural extractor combining the harvested SQLite landmarks + bounded head/tail excerpts of older turns.
   - Sets `degraded = True`, `summary_source = "deterministic_excerpt"`, and `failure_reason = "<exact error>"`.
   - Emits `CONTEXT_COMPACTED(degraded=True)` and displays a **prominent yellow warning banner** in the TUI / `stderr`—never pretending high-fidelity summarization succeeded.
2. **Context Overflow Guard:** If a provider still returns `context_length_exceeded` (e.g., due to a `fallback` context window estimate being larger than the model's real limit):
   - In Tier 3 retry: attempt one emergency aggressive compaction pass if not already compacted.
   - If still overflowing, fail clearly with the exact provenance hint (e.g., telling the user to configure `model_overrides.<model>.context_window` or run `/compact`).
3. **Per-Agent Isolation:** Each subagent maintains its own `ContextManager` state and independent compaction thresholds based on its own `context_window`—compacting a subagent never alters the parent's context.
