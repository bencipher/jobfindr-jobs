import unittest

from jobfindr_etl.normalization import normalize_raw_job
from jobfindr_etl.schemas import RawJobEnvelope, V0ExperienceLevel, WorkMode
from jobfindr_etl.taxonomy import classify_occupation, extract_skills
from jobfindr_etl.url_utils import canonicalize_url, normalize_company_domain


def _envelope(**overrides) -> RawJobEnvelope:
    base = {
        "source_key": "greenhouse:acme",
        "adapter": "greenhouse",
        "source_record_id": "101",
        "company_raw": "Acme Corp Inc.",
        "company_website_raw": "https://www.acme.io/careers",
        "title_raw": "Senior Backend Engineer",
        "location_raw": "Remote - EMEA",
        "description_html": (
            "<h2>About</h2><p>Build reliable Python services.</p>"
            "<h3>Responsibilities</h3><ul><li><p>Design distributed PostgreSQL schemas</p></li></ul>"
            "<h3>Requirements</h3><ul><li><strong>Python:</strong> 5+ years of experience building APIs</li></ul>"
            "<h3>Benefits</h3><ul><li>Health insurance and learning stipend</li></ul>"
            "<h3>Equal Opportunity</h3><p>We are an equal opportunity employer.</p>"
        ),
        "posting_url": "https://boards.greenhouse.io/acme/jobs/101?utm_source=x&gh_src=abc",
        "application_url": "https://boards.greenhouse.io/acme/jobs/101?utm_medium=cpc#app",
        "salary_raw": "$100,000 - $130,000 / year",
        "raw_hash": "hash-101",
    }
    base.update(overrides)
    return RawJobEnvelope(**base)


class TestTaxonomyAndNormalization(unittest.TestCase):
    def test_specific_roles_not_swallowed_by_broad_engineering_and_no_go_verb_skill(self):
        recruiter = classify_occupation("Technical Recruiter, Engineering", department="Engineering")
        self.assertEqual(recruiter.occupation_category, "hr_recruiting")
        self.assertFalse(recruiter.is_tech_role)

        data_eng = classify_occupation("Data Engineer", department="Engineering")
        self.assertEqual(data_eng.occupation_category, "data_analytics")
        self.assertTrue(data_eng.is_tech_role)

        # Bare English verb "go" must NOT be extracted as a skill
        skills = extract_skills("Ready to go to market with our sales team using HubSpot.")
        self.assertNotIn("go", skills)
        self.assertIn("hubspot", skills)

    def test_multi_occupation_non_tech_and_unknown_preserved(self):
        cs = classify_occupation("Customer Support Specialist", source_category="Support")
        self.assertEqual(cs.occupation_category, "customer_support")
        self.assertFalse(cs.is_tech_role)

        va = classify_occupation("Executive Virtual Assistant")
        self.assertEqual(va.occupation_category, "virtual_assistance")
        self.assertFalse(va.is_tech_role)

        sales = classify_occupation("Outbound Telemarketing Specialist")
        self.assertEqual(sales.occupation_category, "sales")
        self.assertFalse(sales.is_tech_role)

        unknown = classify_occupation("Quantum Sommelier Coordinator", source_category="Hospitality Lab")
        self.assertEqual(unknown.occupation_category, "uncategorized")
        self.assertFalse(unknown.is_tech_role)
        self.assertIn("Hospitality Lab", unknown.specialization_tags)

    def test_nested_html_tags_in_list_items_and_stop_headings_preserved(self):
        rec = normalize_raw_job(_envelope())
        self.assertEqual(rec.canonical_source_job_url, "https://boards.greenhouse.io/acme/jobs/101")
        self.assertEqual(rec.company_normalized_domain, "acme.io")
        self.assertEqual(rec.occupation_category, "technology")
        self.assertTrue(rec.is_tech_role)
        self.assertEqual(rec.work_mode, WorkMode.REMOTE)
        self.assertEqual(rec.experience_level, V0ExperienceLevel.SENIOR)
        self.assertEqual(rec.salary_min, 100000.0)
        self.assertEqual(rec.salary_max, 130000.0)
        self.assertEqual(rec.salary_currency, "USD")
        self.assertEqual(rec.salary_period, "year")
        self.assertEqual(rec.responsibilities, ["Design distributed PostgreSQL schemas"])
        # Nested <strong> inside <li> must NOT drop trailing text!
        self.assertEqual(rec.requirements, ["Python: 5+ years of experience building APIs"])
        self.assertEqual(rec.benefits, ["Health insurance and learning stipend"])
        self.assertIn("python", rec.skills)

    def test_lead_generation_and_years_in_business_do_not_falsely_label_senior(self):
        rec = normalize_raw_job(
            _envelope(
                title_raw="Lead Generation Specialist",
                description_html="<p>Our company has 15+ years in business serving retail clients.</p>",
            )
        )
        self.assertIsNone(rec.experience_level)

    def test_intermediate_maps_to_valid_v0_middle_enum(self):
        rec = normalize_raw_job(_envelope(title_raw="Intermediate Operations Specialist", experience_raw="Intermediate"))
        self.assertEqual(rec.experience_level, V0ExperienceLevel.MIDDLE)
        self.assertEqual(rec.occupation_category, "operations")
        self.assertFalse(rec.is_tech_role)

    def test_ats_hosts_not_treated_as_company_domain(self):
        self.assertIsNone(normalize_company_domain("https://boards.greenhouse.io/acme"))
        self.assertEqual(normalize_company_domain("https://www.paystack.com/about"), "paystack.com")
        self.assertEqual(
            canonicalize_url("https://jobs.lever.co/paystack/abc/?lever-source=li&utm_campaign=q1"),
            "https://jobs.lever.co/paystack/abc",
        )


if __name__ == "__main__":
    unittest.main()
