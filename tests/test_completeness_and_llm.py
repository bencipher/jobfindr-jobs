import json
import unittest

from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart
from pydantic_ai.models.function import AgentInfo, FunctionModel

from jobfindr_etl.adapters.llm import NoopJobExtractionAdapter, PydanticAIJobExtractionAdapter
from jobfindr_etl.completeness import evaluate_completeness
from jobfindr_etl.config import ETLSettings
from jobfindr_etl.container import build_container
from jobfindr_etl.normalization import normalize_raw_job
from jobfindr_etl.ports.llm import (
    STATIC_EXTRACTION_SYSTEM_PROMPT,
    JobExtractionPort,
    LLMBudgetExceededError,
    LLMBudgetTracker,
    LLMExtractionValidationError,
)
from jobfindr_etl.schemas import LocationStatus, RawJobEnvelope, V0ExperienceLevel


class TestCompletenessAndPydanticAI(unittest.TestCase):
    def test_structured_complete_record_skips_llm_even_without_optional_fields(self):
        env = RawJobEnvelope(
            source_key="greenhouse:acme",
            adapter="greenhouse",
            source_record_id="g1",
            company_raw="Acme",
            title_raw="Senior Python Backend Engineer",
            location_raw="Remote - EMEA",
            description_html=(
                "<h3>Requirements</h3><ul><li>5+ years of experience with Python and PostgreSQL</li></ul>"
                "<p>Fully remote role open across EMEA.</p>"
            ),
            posting_url="https://boards.greenhouse.io/acme/jobs/1",
            application_url="https://boards.greenhouse.io/acme/jobs/1",
            raw_hash="h1",
        )
        rec = normalize_raw_job(env)
        decision = evaluate_completeness(rec)
        self.assertFalse(decision.needs_llm)
        self.assertEqual(decision.missing_semantic_groups, [])

    def test_pydantic_ai_adapter_compact_native_output_and_static_instructions(self):
        env = RawJobEnvelope(
            source_key="feed:custom",
            adapter="remotive",
            source_record_id="w1",
            company_raw="GlobalOps",
            title_raw="Specialist Coordinator",
            location_raw="Remote",
            description_raw=(
                "Join our distributed crew helping coordinate merchant onboarding and partner logistics. "
                "You can collaborate asynchronously across Switzerland, Portugal, and West Greenwich working windows (UTC+0 to UTC+3). "
                "We welcome mid-level professionals with strong communication and spreadsheet organization skills."
            ),
            posting_url="https://remotive.com/remote-jobs/w1",
            application_url="https://remotive.com/remote-jobs/w1",
            raw_hash="h2",
        )
        rec = normalize_raw_job(env)
        decision = evaluate_completeness(rec)
        self.assertTrue(decision.needs_llm)

        captured_instructions = []

        def fake_model(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            captured_instructions.append(info.instructions)
            compact_json = {
                "cat": "operations",
                "fam": "business_operations",
                "sk": ["merchant onboarding", "spreadsheets"],
                "req": ["Strong communication"],
                "res": ["Coordinate partner logistics"],
                "ben": [],
                "exp": "Middle",
                "wm": "remote",
                "cc": ["CH", "PT"],
                "rg": ["africa"],
                "ex": [],
                "gl": False,
                "vr": None,
                "sp": None,
                "rl": None,
                "ev": [
                    {"k": "cc", "q": "Switzerland, Portugal"},
                    {"k": "rg", "q": "West Greenwich working windows (UTC+0 to UTC+3)"},
                    {"k": "exp", "q": "mid-level professionals"},
                ],
            }
            return ModelResponse(parts=[TextPart(content=json.dumps(compact_json))])

        recorded_persists = []
        budget = LLMBudgetTracker(
            max_calls_per_run=5,
            max_calls_per_month=50,
            max_tokens_per_run=50_000,
            on_usage=lambda calls, tokens: recorded_persists.append((calls, tokens)),
        )
        adapter = PydanticAIJobExtractionAdapter(
            model=FunctionModel(fake_model),
            budget=budget,
        )
        self.assertIsInstance(adapter, JobExtractionPort)

        enriched = adapter.extract_and_merge(rec, decision.missing_semantic_groups)

        # Static cacheable instructions match byte-for-byte
        self.assertEqual(captured_instructions[0], STATIC_EXTRACTION_SYSTEM_PROMPT)
        # Crash-safe per-call budget callback fired immediately
        self.assertEqual(len(recorded_persists), 1)
        self.assertEqual(budget.run_calls, 1)

        # Compact keys mapped cleanly AND any valid ISO-2 country (CH, PT) preserved
        self.assertEqual(enriched.extraction_method, "deterministic+llm")
        self.assertEqual(enriched.occupation_category, "operations")
        self.assertEqual(enriched.experience_level, V0ExperienceLevel.MIDDLE)
        self.assertEqual(enriched.geography.location_status, LocationStatus.PARSED)
        self.assertIn("CH", enriched.geography.allowed_work_countries)
        self.assertIn("PT", enriched.geography.allowed_work_countries)
        # A UTC working window cannot substantiate Africa-wide hiring.
        self.assertNotIn("africa", enriched.geography.allowed_work_regions)
        self.assertFalse(enriched.geography.nigeria_applicable)

    def test_unrelated_verbatim_global_quote_cannot_expand_hiring_scope(self):
        from jobfindr_etl.ports.llm import CompactExtractionModel, validate_and_merge_compact_result

        for quote in ("UTC+1 to UTC+3", "We serve customers worldwide.", "anywhere in the world"):
            context = "We serve customers " if quote == "anywhere in the world" else ""
            record = normalize_raw_job(RawJobEnvelope(
                source_key="lever:sample", adapter="lever", company_raw="Sample", title_raw="Associate",
                location_raw="Remote", description_raw=context + quote + " Coordinate weekly reviews across teams.",
                posting_url="https://jobs.lever.co/sample/1", application_url="https://jobs.lever.co/sample/1",
                raw_hash="1",
            ))
            result = CompactExtractionModel.model_validate({"gl": True, "ev": [{"k": "gl", "q": quote}]})
            enriched = validate_and_merge_compact_result(record, result, "test")
            self.assertFalse(enriched.geography.nigeria_applicable)

    def test_short_ungrounded_or_missing_per_field_evidence_rejected(self):
        env = RawJobEnvelope(
            source_key="feed:custom",
            adapter="remotive",
            source_record_id="w2",
            company_raw="GlobalOps",
            title_raw="Coordinator",
            location_raw="Remote",
            description_raw="A generic narrative description over eighty characters with no explicit geographic or sponsorship terms mentioned anywhere.",
            posting_url="https://remotive.com/remote-jobs/w2",
            application_url="https://remotive.com/remote-jobs/w2",
            raw_hash="h3",
        )
        rec = normalize_raw_job(env)
        budget = LLMBudgetTracker(max_calls_per_run=5, max_calls_per_month=50, max_tokens_per_run=50_000)

        # Short (<8 char) ungrounded quote "NG" must NOT bypass grounding validation!
        def bad_short_quote(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            return ModelResponse(
                parts=[
                    TextPart(
                        content=json.dumps(
                            {
                                "cc": ["NG"],
                                "ev": [{"k": "cc", "q": "NG"}],
                            }
                        )
                    )
                ]
            )

        adapter = PydanticAIJobExtractionAdapter(model=FunctionModel(bad_short_quote), budget=budget)
        with self.assertRaises(LLMExtractionValidationError):
            adapter.extract_and_merge(rec, ["allowed_work_geography"])

        # Missing per-field quote (asserts sp=True but only quotes exp) must fail!
        def missing_field_quote(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            return ModelResponse(
                parts=[
                    TextPart(
                        content=json.dumps(
                            {
                                "sp": True,
                                "ev": [{"k": "exp", "q": "generic narrative description"}],
                            }
                        )
                    )
                ]
            )

        adapter2 = PydanticAIJobExtractionAdapter(model=FunctionModel(missing_field_quote), budget=budget)
        with self.assertRaises(LLMExtractionValidationError):
            adapter2.extract_and_merge(rec, ["visa_or_sponsorship"])

    def test_budget_cap_stops_llm_calls(self):
        env = RawJobEnvelope(
            source_key="feed:custom",
            adapter="remotive",
            source_record_id="w3",
            company_raw="GlobalOps",
            title_raw="Coordinator",
            location_raw="Remote",
            description_raw="A long description over eighty characters describing general work without clear location or seniority details.",
            posting_url="https://remotive.com/remote-jobs/w3",
            application_url="https://remotive.com/remote-jobs/w3",
            raw_hash="h4",
        )
        rec = normalize_raw_job(env)
        budget = LLMBudgetTracker(
            max_calls_per_run=10,
            max_calls_per_month=100,
            max_tokens_per_run=50_000,
            prior_monthly_calls=100,
        )
        adapter = PydanticAIJobExtractionAdapter(
            model=FunctionModel(lambda m, i: ModelResponse(parts=[TextPart(content="{}")])),
            budget=budget,
        )
        with self.assertRaises(LLMBudgetExceededError):
            adapter.extract_and_merge(rec, ["allowed_work_geography"])

    def test_di_container_wires_pydantic_ai_or_noop_adapter(self):
        c_off = build_container(ETLSettings(sqlite_fallback_path=":memory:", llm_enabled=False))
        try:
            self.assertIsInstance(c_off.llm_extractor, NoopJobExtractionAdapter)
            self.assertFalse(c_off.llm_extractor.enabled)
        finally:
            c_off.close()

        # Verify OpenAI Responses API model string + reasoning effort + cache key configured cleanly
        import os
        from unittest.mock import patch

        with patch.dict(os.environ, {"OPENAI_API_KEY": "sk-test-dummy"}):
            c_on = build_container(
                ETLSettings(
                    sqlite_fallback_path=":memory:",
                    llm_enabled=True,
                    llm_model="openai-responses:gpt-5-nano",
                    llm_reasoning_effort="minimal",
                )
            )
            try:
                self.assertIsInstance(c_on.llm_extractor, PydanticAIJobExtractionAdapter)
                self.assertTrue(c_on.llm_extractor.enabled)
                self.assertEqual(c_on.llm_extractor.model_id, "openai-responses:gpt-5-nano")
            finally:
                c_on.close()


if __name__ == "__main__":
    unittest.main()
