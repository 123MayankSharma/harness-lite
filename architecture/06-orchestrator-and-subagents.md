# 06 — Agent Orchestrator, Subagent Lifecycle & Git Worktree Isolation

## 1. `AgentOrchestrator` Responsibilities

`AgentOrchestrator` is the control plane that binds the event queue, state machine, worker pool, subagent lifecycle, and Git worktrees together:

- **`Scheduler`:** Consumes events from `DurableQueueAdapter`, applies idempotent WAL→SQLite state projections, checks unblocked dependencies, and enqueues `READY` agents onto the in-memory `AgentRunQueue`.
- **`LifecycleManager`:** Creates root and child agents, enforces concurrency (`max_concurrent`) and nesting (`max_depth`) limits, evaluates `SubagentStart` / `SubagentStop` hooks, tracks parent-child dependencies (`BLOCKED`), and cascades cancellations.
- **`WorkerPool`:** Bounded async worker coroutines (managed via `anyio.create_task_group()`) that pull `RunnableAgentTicket`s from `AgentRunQueue`, acquire optimistic `RUNNING` ownership, and execute `AgentRuntime` until completion or suspension.
- **`WorktreeManager`:** Provisions isolated Git worktrees for code-modifying subagents, generates reviewable diffs, detects merge conflicts, and executes merges ONLY when explicitly authorized by the parent agent or user.

---

## 2. Subagent Data Model

Every spawned subagent carries the following explicit fields (persisted in SQLite `agents` + `checkpoints` + `worktrees`):

```python
class SubagentSpec(BaseModel):
    subagent_id: str                     # Unique UUIDv7 (also stored as agents.agent_id)
    parent_agent_id: str                 # Parent agent ID (root or another subagent)
    session_id: str                      # Enclosing session
    name: str                            # Display label, e.g. "coder-auth-1"
    profile: str                         # "explorer" | "coder" | "reviewer" | custom profile
    context_window: int                  # Effective token budget for this subagent's model
    conversation_history_ref: str        # Pointer to WAL/checkpoint conversation stream (isolated from parent)
    tool_permissions: PermissionScope    # Strictly scoped allow/deny/mode permissions (attenuated by profile)
    execution_state: AgentState          # Current canonical state machine value
    working_directory: Path              # Isolated Git worktree path (for code edits) or repo root (read-only)
    checkpoint_id: str                   # Latest committed checkpoint ID
    worktree_id: str | None = None       # Reference to worktrees table when isolated worktree is active
    depth: int                           # 1 for direct child of root, <= max_depth
    mode: Literal["sync", "async"]       # Execution mode requested by parent
```

### Isolation Guarantees
1. **Isolated Conversation History:** Subagents receive ONLY their explicit task prompt, profile system prompt, `AGENTS.md`, and precisely retrieved medium/long-term memory—never the parent's bloated conversation transcript.
2. **Permission Attenuation:** A subagent can NEVER possess broader permissions than its profile allows or bypass global `deny` rules.
3. **Separate Checkpointing:** A subagent can pause for approval (`WAITING_FOR_APPROVAL`) or ask the user a question (`WAITING_FOR_INPUT`), release its worker, and resume cleanly without blocking sibling subagents.

---

## 3. Subagent Profiles & Lifecycle Hooks

### Built-In & Custom Profiles
Discovered and merged in order: Built-in (`explorer`, `coder`, `reviewer`) → User (`~/.harness-lite/agents/*.md`) → Project (`<workspace>/.harness-lite/agents/*.md`).

| Built-In Profile | Purpose | Default Tools | Requires Worktree? |
|---|---|---|---|
| `explorer` | Fast read-only codebase research & Q&A | `read_file`, `glob`, `grep`, `list_agents` | **No** (shares repo read-only) |
| `coder` | Implementing features, bug fixes, tests | `read_file`, `write_file`, `edit_file`, `glob`, `grep`, `shell`, `ask_user` | **Yes** (dedicated Git worktree) |
| `reviewer` | Diff auditing, bug finding, static checks | `read_file`, `glob`, `grep`, `shell` (read/test only) | **No** (inspects repo or target worktree read-only) |

### Hooks
- **`SubagentStart`:** Evaluated before allocating resources or worktrees; exit code `2` blocks spawn and returns structured denial to the parent agent.
- **`SubagentStop`:** Runs after subagent enters terminal state (`COMPLETED`, `FAILED`, `CANCELLED`).

---

## 4. Sync vs Async Spawning & `BLOCKED` Dependency Resolution

```mermaid
sequenceDiagram
    participant Parent as Parent Agent (RUNNING)
    participant Orch as AgentOrchestrator
    participant WT as WorktreeManager
    participant ChildA as Subagent A (coder)
    participant ChildB as Subagent B (coder)

    Parent->>Orch: spawn_agent(coder, task A, mode=async)
    Orch->>WT: create_worktree(session, ChildA)
    Orch-->>ChildA: AGENT_SPAWNED → CREATED → READY

    Parent->>Orch: spawn_agent(coder, task B, mode=async)
    Orch->>WT: create_worktree(session, ChildB)
    Orch-->>ChildB: AGENT_SPAWNED → CREATED → READY

    Parent->>Orch: wait_agent([ChildA, ChildB], mode=ALL)
    Orch->>Orch: Insert agent_dependencies rows
    Orch->>Parent: Checkpoint (WAITING_FOR_DEPENDENCIES)<br/>RUNNING → BLOCKED · Release Parent Worker

    par Parallel Execution in Isolated Worktrees
        ChildA->>ChildA: Edits files in .harness-lite/worktrees/ChildA
        ChildA->>Orch: AGENT_COMPLETED + worktree_diff_A
    and
        ChildB->>ChildB: Edits files in .harness-lite/worktrees/ChildB
        ChildB->>Orch: AGENT_COMPLETED + worktree_diff_B
    end

    Orch->>Orch: Mark both dependencies satisfied
    Orch->>Parent: BLOCKED → READY · Enqueue on AgentRunQueue
    Parent->>Parent: Resume from checkpoint with both summaries & diffs
    Parent->>WT: Present diffs to user / invoke merge_worktree for chosen changes
```

### Cancellation Cascade
When the user confirms `Ctrl+C` or runs `/cancel`, the root agent and all its descendants stop. `/cancel <agent_id>` stops only that agent's tree:
1. `LifecycleManager` stops the target first, then traverses its descendants in SQLite (`WITH RECURSIVE descendants AS ...`), so a child it was still spawning is included.
2. Cancels every active `anyio.CancelScope` (terminating LLM streams and killing subprocess process groups cleanly).
3. Marks pending HITL `pending_requests` for those agents as `CANCELLED`.
4. Transitions all non-terminal descendants to `CANCELLED`, writes `AGENT_CANCELLED` to WAL, and safely cleans up clean/unmerged temporary worktrees according to retention policy.

---

## 5. Git Worktree Isolation & Merge Workflow

Whenever a subagent has code-modification capability (e.g., `coder` profile or `write_file`/`edit_file` allowed) inside a Git repository:

### 5.1 Provisioning
1. `WorktreeManager` verifies repository status and records `base_commit_sha = git rev-parse HEAD`.
2. Creates a dedicated branch and directory under `<workspace>/.harness-lite/worktrees/<session_id>/<subagent_id>` (ignored by `.gitignore` / `.git/info/exclude`):
   ```text
   git worktree add -b harness/<session_short>/<subagent_short> <worktree_path> <base_commit_sha>
   ```
3. Persists a row in SQLite `worktrees` (`status = 'ACTIVE'`), and binds `subagent.working_directory = worktree_path` so `PermissionManager`'s symlink-safe `path_guard` restricts the subagent **strictly** to its own worktree!
4. *(Non-Git Workspace Fallback)*: If the workspace is not a Git repository, `WorktreeManager` notifies the parent/user and either runs in an isolated snapshot copy directory or requires explicit confirmation before direct workspace modification.

### 5.2 Completion & Review (Never Auto-Merge Silently)
When the subagent finishes (`AGENT_COMPLETED`):
1. `WorktreeManager` stages and inspects all changes in the worktree (committing to the subagent's temporary branch `harness/<session>/<subagent>` so state is immutable and diffable).
2. Computes:
   - Changed files list & insertions/deletions (`diff_stats_json`)
   - Unified diff stored as a referenced artifact
   - Dry-run merge conflict check (`git merge-tree --write-tree HEAD <subagent_branch>`) against the current main workspace `HEAD`
3. Updates `worktrees.status = 'READY_FOR_REVIEW'` (or `'CONFLICT'` if conflicts exist).
4. **Does NOT automatically merge into the main workspace.** Instead, it returns the summary, changed files, conflict status, and `worktree_id` to the parent agent and displays a preview in the UI.

### 5.3 Explicit Merge or Discard Decision
Only the **parent agent (with tool approval)** or the **user directly** decides what happens to each worktree:

| Action | Mechanics | Result |
|---|---|---|
| **Merge (Squash / Cherry-Pick / Fast-Forward)** | Requires `PermissionManager` approval (`merge_worktree` tool) or explicit user command. Applies changes cleanly to main workspace, emits `WORKTREE_MERGED`, sets `status = 'MERGED'`, removes worktree & temporary branch. | Chosen subagent changes land in user's workspace cleanly. |
| **Partial / Selective File Apply** | User or parent selects specific file paths from `<subagent_branch>` (`git checkout <branch> -- <files>`), leaving unwanted edits behind. | Fine-grained multi-subagent selection (e.g., accept Subagent A's implementation + Subagent B's tests). |
| **Discard** | Emits `WORKTREE_DISCARDED`, removes worktree (`git worktree remove --force`) and deletes temp branch, sets `status = 'DISCARDED'`. | Zero pollution of main workspace. |
| **Keep Branch** | Removes worktree directory but preserves Git branch for manual `git merge` / `git diff` by the user. | Safe fallback on complex merge conflicts. |

---

## 6. Subagent Observability (Non-Negotiable UX Contract)

- **Real-Time Live Metrics:** Every subagent streams `SUBAGENT_METRICS_TICK` (`turns`, `tool_calls`, `active_tool`, `elapsed_s`, `cost`, `state`) to the Textual UI—never stuck at `0` until completion.
- **Full Transcript Durability:** Every subagent's messages, tool calls, and `tool_output_id` references live in WAL + SQLite (and can be exported/viewed cleanly as JSONL logs).
- **Completion Preview & Deep Inspector:**
  - On completion, renders a dimmed 2–3 line output preview plus worktree diff summary (`+42 -8 across 3 files · ready to merge`) and `/agents <id>` link.
  - Async completions surface visibly in the REPL AND inject a structured completion notice into the parent LLM's next turn.
  - `/agents <id|#>` displays full metadata, prompt, state machine timeline, worktree diff status, tool transcript, and log location.
