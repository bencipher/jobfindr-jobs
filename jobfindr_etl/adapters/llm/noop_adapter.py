"""Null-object LLM adapter used when weak-structure LLM fallback is disabled."""

from __future__ import annotations

from typing import List

from ...ports.llm import LLMBudgetTracker
from ...schemas import NormalizedJobRecord


class NoopJobExtractionAdapter:
    """Safe no-op implementation of `JobExtractionPort`."""

    def __init__(self, budget: LLMBudgetTracker) -> None:
        self._budget = budget

    @property
    def enabled(self) -> bool:
        return False

    @property
    def model_id(self) -> str:
        return "none"

    @property
    def budget(self) -> LLMBudgetTracker:
        return self._budget

    def extract_and_merge(
        self,
        record: NormalizedJobRecord,
        missing_groups: List[str],
    ) -> NormalizedJobRecord:
        return record
