"""ContextManager, token budget allocation, and 4-tier incremental landmark-preserving compactor."""

from harness_lite.context.compactor import (
    CompactionResult,
    CompactionTier,
    IncrementalCompactor,
    PreparedCompactionDraft,
    estimate_messages_tokens,
    estimate_text_tokens,
)
from harness_lite.context.manager import ContextManager

__all__ = [
    "CompactionResult",
    "CompactionTier",
    "ContextManager",
    "IncrementalCompactor",
    "PreparedCompactionDraft",
    "estimate_messages_tokens",
    "estimate_text_tokens",
]
