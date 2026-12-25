"""Single isolated PydanticAI adapter implementing `JobExtractionPort`.

Why PydanticAI here:
- Model-agnostic via one config string (`openai-responses:gpt-5-nano`, `openai-responses:gpt-6-luna`,
  `anthropic:claude-haiku-5-5`, `google-gla:gemini-2.5-flash-lite`, etc.) — swap providers without
  touching pipeline or domain code.
- Uses OpenAI's Responses API (`openai-responses:gpt-5-nano`) instead of legacy Chat Completions,
  with explicit `openai_reasoning_effort` and `openai_prompt_cache_key` for cost control.
- Separates static cacheable `instructions=STATIC_EXTRACTION_SYSTEM_PROMPT` from dynamic per-job
  user prompts so provider prompt caching applies automatically across calls.
- Uses `NativeOutput(CompactExtractionModel)` for strict native JSON Schema enforcement with compact
  short output keys (zero hand-maintained schema dicts).
"""

from __future__ import annotations

from typing import List, Optional, Union

from pydantic_ai import Agent, NativeOutput
from pydantic_ai.models import Model
from pydantic_ai.settings import ModelSettings
from pydantic_ai.usage import RunUsage

from ...ports.llm import (
    STATIC_EXTRACTION_SYSTEM_PROMPT,
    CompactExtractionModel,
    LLMBudgetExceededError,
    LLMBudgetTracker,
    build_dynamic_user_message,
    validate_and_merge_compact_result,
)
from ...schemas import NormalizedJobRecord


def _build_model_settings(
    model_spec: Union[str, Model],
    *,
    timeout_seconds: float,
    reasoning_effort: str,
    prompt_cache_key: str,
) -> ModelSettings:
    """Apply provider-optimal caching & reasoning settings while staying model-swappable."""
    is_openai_responses = isinstance(model_spec, str) and model_spec.startswith("openai-responses:")
    if not is_openai_responses and not isinstance(model_spec, str):
        is_openai_responses = type(model_spec).__name__ == "OpenAIResponsesModel"
    if is_openai_responses:
        from pydantic_ai.models.openai import OpenAIResponsesModelSettings

        return OpenAIResponsesModelSettings(
            timeout=timeout_seconds,
            openai_reasoning_effort=reasoning_effort,  # type: ignore[typeddict-item]
            openai_prompt_cache_key=prompt_cache_key,
            openai_store=False,
        )
    return ModelSettings(timeout=timeout_seconds, temperature=0.0)


class PydanticAIJobExtractionAdapter:
    """Single hexagonal LLM adapter powered by PydanticAI."""

    def __init__(
        self,
        *,
        model: Union[str, Model] = "openai-responses:gpt-5-nano",
        budget: LLMBudgetTracker,
        timeout_seconds: float = 30.0,
        reasoning_effort: str = "minimal",
        prompt_cache_key: str = "jobfindr-etl-extract-v3",
        retries: int = 2,
    ) -> None:
        self._model_spec = model
        self._model_label = model if isinstance(model, str) else getattr(model, "model_name", type(model).__name__)
        self._budget = budget

        settings = _build_model_settings(
            model,
            timeout_seconds=timeout_seconds,
            reasoning_effort=reasoning_effort,
            prompt_cache_key=prompt_cache_key,
        )
        # Static instructions stay at the cacheable prefix; dynamic job text is passed as user_prompt
        self._agent: Agent[None, CompactExtractionModel] = Agent(
            model=model,
            instructions=STATIC_EXTRACTION_SYSTEM_PROMPT,
            output_type=NativeOutput(CompactExtractionModel),
            model_settings=settings,
            retries=retries,
        )

    @property
    def enabled(self) -> bool:
        return True

    @property
    def model_id(self) -> str:
        return self._model_label

    @property
    def budget(self) -> LLMBudgetTracker:
        return self._budget

    def extract_and_merge(
        self,
        record: NormalizedJobRecord,
        missing_groups: List[str],
    ) -> NormalizedJobRecord:
        if not self._budget.can_call():
            raise LLMBudgetExceededError("Configured per-run or monthly LLM budget reached.")

        user_prompt = build_dynamic_user_message(record, missing_groups)
        run_usage = RunUsage()
        try:
            result = self._agent.run_sync(user_prompt, usage=run_usage)
        finally:
            # Always record actual billable requests/tokens even when retries exhaust and raise!
            request_count = int(getattr(run_usage, "requests", 0) or 0)
            total_tokens = int((run_usage.input_tokens or 0) + (run_usage.output_tokens or 0))
            cached_tokens = int(run_usage.cache_read_tokens or 0)
            if request_count > 0 or total_tokens > 0:
                self._budget.record(
                    total_tokens,
                    cached_input_tokens=cached_tokens,
                    calls=max(1, request_count),
                )

        return validate_and_merge_compact_result(record, result.output, self._model_label)
