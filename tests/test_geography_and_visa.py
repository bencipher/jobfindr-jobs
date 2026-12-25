import unittest

from jobfindr_etl.geography import detect_work_mode, extract_geography_facts, is_job_visible_for_country
from jobfindr_etl.schemas import LocationStatus, WorkMode


class TestGeographyAndVisaRules(unittest.TestCase):
    def test_non_hiring_and_exclusion_language_does_not_open_nigeria(self):
        for statement in (
            "We are a global company with customers in Nigeria and Europe.",
            "You must be based in Europe. This role supports our Africa sales team.",
            "Our staff work across Africa. This opening is restricted to Kenya.",
            "This is a worldwide remote position, except for residents of Nigeria.",
            "Work from anywhere in the world. We do not hire in Nigeria.",
            "You must work within UTC+1 to UTC+3.",
            "Applicants based in Nigeria are not eligible.",
            "Remote worldwide except for candidates in Nigeria.",
            "Candidates outside Nigeria only.",
            "We have offices located in Nigeria.",
        ):
            with self.subTest(statement=statement):
                geo = extract_geography_facts("Remote", "Associate", statement)
                self.assertFalse(is_job_visible_for_country(geo, "NG"))
        local = "Candidates based in Nigeria only. Applicants outside Nigeria are not eligible."
        self.assertTrue(is_job_visible_for_country(extract_geography_facts("Remote", "Associate", local), "NG"))
        positive = "Our customers are in Europe. Candidates based anywhere in EMEA can work remotely."
        self.assertTrue(is_job_visible_for_country(extract_geography_facts("Remote", "Associate", positive), "NG"))

    def test_hybrid_attendance_can_qualify_a_remote_flag(self):
        positive = "We follow a hybrid work model, and for this role, there is an expectation of office attendance."
        negative = "This is not a hybrid work model for this role."
        self.assertEqual(detect_work_mode("Tampa", "Advocate", "Details " * 300 + "#LI-Hybrid"), WorkMode.HYBRID)
        self.assertEqual(detect_work_mode("New York", "Director", positive, "remote"), WorkMode.HYBRID)
        self.assertEqual(detect_work_mode("Remote", "Director", negative, "remote"), WorkMode.REMOTE)

    def test_explicit_nigeria_role_visible_to_nigeria(self):
        geo = extract_geography_facts("Remote - Lagos, Nigeria", "Backend Engineer", "Open to applicants in Nigeria.")
        self.assertEqual(geo.location_status, LocationStatus.PARSED)
        self.assertIn("NG", geo.allowed_work_countries)
        self.assertTrue(geo.nigeria_applicable)
        self.assertTrue(geo.africa_applicable)
        self.assertTrue(geo.emea_applicable)
        self.assertTrue(is_job_visible_for_country(geo, "NG"))

    def test_africa_and_emea_remain_distinct_labels(self):
        africa_geo = extract_geography_facts("Remote - Africa", "Product Designer", "Hiring across Africa.")
        emea_geo = extract_geography_facts("Remote - EMEA", "Customer Support Lead", "Hiring across EMEA timezones.")

        self.assertIn("africa", africa_geo.allowed_work_regions)
        self.assertNotIn("emea", africa_geo.allowed_work_regions)
        self.assertTrue(africa_geo.nigeria_applicable)
        self.assertTrue(africa_geo.africa_applicable)

        self.assertIn("emea", emea_geo.allowed_work_regions)
        self.assertNotIn("africa", emea_geo.allowed_work_regions)
        self.assertTrue(emea_geo.emea_applicable)
        self.assertTrue(emea_geo.nigeria_applicable)
        self.assertTrue(is_job_visible_for_country(emea_geo, "GB"))
        self.assertFalse(is_job_visible_for_country(africa_geo, "GB"))

    def test_global_worldwide_role_visible_globally(self):
        geo = extract_geography_facts("Remote - Worldwide", "Operations Manager", "Work from anywhere in the world.")
        self.assertTrue(geo.global_remote)
        self.assertTrue(geo.nigeria_applicable)
        self.assertTrue(is_job_visible_for_country(geo, "NG"))
        self.assertTrue(is_job_visible_for_country(geo, "US"))

    def test_worldwide_in_company_bio_does_not_leak_germany_job_to_nigeria(self):
        geo = extract_geography_facts(
            "Remote - Germany",
            "Marketing Manager",
            "Our SaaS platform serves over 10,000 enterprise customers worldwide.",
        )
        self.assertFalse(geo.global_remote)
        self.assertEqual(geo.allowed_work_countries, ["DE"])
        self.assertFalse(geo.nigeria_applicable)

    def test_domestic_relocation_without_visa_sponsorship_does_not_leak_to_nigeria(self):
        geo = extract_geography_facts(
            "Austin, TX",
            "Systems Engineer",
            "Must be authorized to work in the United States. Relocation assistance is available for domestic moves.",
        )
        self.assertIn("US", geo.allowed_work_countries)
        self.assertTrue(geo.relocation_supported)
        self.assertIsNone(geo.sponsorship_available)
        self.assertFalse(geo.nigeria_applicable)

    def test_african_american_eeo_boilerplate_does_not_leak_us_job_to_africa(self):
        geo = extract_geography_facts(
            "Remote",
            "Operations Specialist",
            "Work remotely from our US offices.\nEqual Opportunity Employer: we welcome African American, veteran, and diverse applicants.",
        )
        self.assertNotIn("africa", geo.allowed_work_regions)
        self.assertFalse(geo.nigeria_applicable)

    def test_not_remote_and_distributed_systems_are_not_classified_remote(self):
        self.assertEqual(
            detect_work_mode("New York, NY (Not Remote)", "Distributed Systems Engineer", "Work in our NYC office."),
            WorkMode.ONSITE,
        )
        self.assertEqual(
            detect_work_mode("Berlin", "Distributed Systems Engineer", "Build reliable low-latency storage engines."),
            WorkMode.UNKNOWN,
        )

    def test_no_rigid_hours_with_visa_sponsorship_is_not_misread_as_no_sponsorship(self):
        geo = extract_geography_facts(
            "Berlin, Germany",
            "Senior Backend Engineer",
            "We have no rigid working hours and we offer visa sponsorship for international engineers.",
        )
        self.assertTrue(geo.sponsorship_available)
        self.assertTrue(geo.nigeria_applicable)

    def test_explicit_nigeria_exclusion_overrides_worldwide(self):
        geo = extract_geography_facts(
            "Remote - Worldwide",
            "Sales Representative",
            "Work from anywhere, excluding Nigeria and sanctioned jurisdictions.",
        )
        self.assertIn("NG", geo.excluded_countries)
        self.assertFalse(geo.nigeria_applicable)
        self.assertTrue(is_job_visible_for_country(geo, "GB"))

    def test_us_only_no_sponsorship_retained_for_us_screened_for_nigeria(self):
        geo = extract_geography_facts(
            "Remote - US Only",
            "Senior Data Engineer",
            "Must be legally authorized to work in the United States. We cannot sponsor visas.",
        )
        self.assertIn("US", geo.allowed_work_countries)
        self.assertTrue(geo.visa_or_authorization_required)
        self.assertFalse(geo.sponsorship_available)
        self.assertFalse(geo.nigeria_applicable)
        self.assertTrue(is_job_visible_for_country(geo, "US"))

    def test_h1b_or_employer_sponsored_relocation_stays_visible_with_signal(self):
        geo = extract_geography_facts(
            "San Francisco, United States",
            "Staff Infrastructure Engineer",
            "We offer H-1B sponsorship available and a full relocation package for international engineers.",
        )
        self.assertTrue(geo.sponsorship_available)
        self.assertTrue(geo.relocation_supported)
        self.assertTrue(geo.nigeria_applicable)

    def test_never_infers_visa_requirement_from_country_alone(self):
        geo = extract_geography_facts(
            "Remote - Germany",
            "Marketing Specialist",
            "Join our team collaborating across European markets.",
        )
        self.assertIn("DE", geo.allowed_work_countries)
        self.assertIsNone(geo.visa_or_authorization_required)
        self.assertIsNone(geo.sponsorship_available)

    def test_unknown_or_bare_remote_excluded_from_nigeria_view_not_dropped(self):
        bare = extract_geography_facts("Remote", "Virtual Assistant", "Help our founder manage calendars and inbox.")
        missing = extract_geography_facts(None, "Accountant", "Manage quarterly bookkeeping and reconciliations.")
        self.assertEqual(bare.location_status, LocationStatus.AMBIGUOUS)
        self.assertFalse(bare.nigeria_applicable)
        self.assertEqual(missing.location_status, LocationStatus.UNKNOWN)
        self.assertFalse(missing.nigeria_applicable)

    def test_london_ontario_is_canada_not_uk(self):
        geo = extract_geography_facts("London, Ontario", "Software Engineer", "Hybrid role in Ontario.")
        self.assertIn("CA", geo.allowed_work_countries)
        self.assertNotIn("GB", geo.allowed_work_countries)

    def test_company_remote_global_team_boilerplate_does_not_override_explicit_header_country_or_region(self):
        # Real Grafana Labs regression: header scopes role to Germany, body says "remote, global team"
        de_geo = extract_geography_facts(
            "Germany (Remote)",
            "AI Staff Application Security Engineer | Germany | Remote",
            "Grafana Labs is a remote, global team building open-source observability.",
        )
        self.assertEqual(de_geo.allowed_work_countries, ["DE"])
        self.assertFalse(de_geo.global_remote)
        self.assertFalse(de_geo.nigeria_applicable)

        # EMEA-scoped header must stay EMEA (visible to NG/GB, NOT falsely global_remote for US)
        emea_geo = extract_geography_facts(
            "Remote - EMEA",
            "Senior Backend Engineer",
            "Join our global remote team working across engineering.",
        )
        self.assertEqual(emea_geo.allowed_work_regions, ["emea"])
        self.assertFalse(emea_geo.global_remote)
        self.assertTrue(emea_geo.nigeria_applicable)
        self.assertFalse(is_job_visible_for_country(emea_geo, "US"))

        # Explicit "Global | Remote" in header IS genuinely global
        global_header_geo = extract_geography_facts(
            "Remote",
            "AI Staff Engineer | Global | Remote",
            "Grafana Labs is a remote, global team.",
        )
        self.assertTrue(global_header_geo.global_remote)
        self.assertTrue(global_header_geo.nigeria_applicable)

    def test_cross_field_remote_plus_global_title_or_emea_territory_or_global_hq_never_leaks(self):
        # 1. "Germany - Remote" + "Global Payroll Specialist" MUST NOT cross-join into "remote global"!
        cross_geo = extract_geography_facts(
            "Germany - Remote",
            "Global Payroll Specialist",
            "Manage German payroll operations remotely.",
        )
        self.assertEqual(cross_geo.allowed_work_countries, ["DE"])
        self.assertFalse(cross_geo.global_remote)
        self.assertFalse(cross_geo.nigeria_applicable)

        # 2. Sales-territory title "Enterprise Account Executive, EMEA" with UK location stays GB-only!
        sales_geo = extract_geography_facts(
            "United Kingdom (Remote)",
            "Enterprise Account Executive, EMEA",
            "Sell cloud infrastructure across EMEA accounts.",
        )
        self.assertEqual(sales_geo.allowed_work_countries, ["GB"])
        self.assertEqual(sales_geo.allowed_work_regions, [])
        self.assertFalse(sales_geo.nigeria_applicable)

        # 3. "Global Headquarters - New York, NY" MUST NOT match _GLOBAL_HEADER_PATTERNS!
        hq_geo = extract_geography_facts(
            "Global Headquarters - New York, NY",
            "Workplace Coordinator",
            "Support our NYC headquarters.",
        )
        self.assertEqual(hq_geo.allowed_work_countries, ["US"])
        self.assertFalse(hq_geo.global_remote)
        self.assertFalse(hq_geo.nigeria_applicable)


if __name__ == "__main__":
    unittest.main()
