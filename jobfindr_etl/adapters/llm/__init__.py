"""Isolated LLM adapter implementations for `JobExtractionPort`."""

from .noop_adapter import NoopJobExtractionAdapter
from .pydantic_ai_adapter import PydanticAIJobExtractionAdapter

__all__ = ["NoopJobExtractionAdapter", "PydanticAIJobExtractionAdapter"]
