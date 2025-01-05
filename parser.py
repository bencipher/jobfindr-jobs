import logging

def parse_response(row, response):
    logging.info("Parsing response.")
    parsed_data = row + [
        response.company.name if response.company else None,
        response.company.description if response.company else None,
        (
            response.company.contact_information.email
            if response.company and response.company.contact_information
            else None
        ),
        (
            response.company.contact_information.phone
            if response.company and response.company.contact_information
            else None
        ),
        (
            response.company.contact_information.address
            if response.company and response.company.contact_information
            else None
        ),
        (
            response.company.contact_information.industry
            if response.company and response.company.contact_information
            else None
        ),
        (
            response.company.contact_information.company_size
            if response.company and response.company.contact_information
            else None
        ),
        (
            response.company.contact_information.website
            if response.company and response.company.contact_information
            else None
        ),
        response.job_title,
        response.job_overview,
        ",".join(response.job_requirements) if response.job_requirements else None,
        (
            ",".join(response.job_responsibilities)
            if response.job_responsibilities
            else None
        ),
        response.job_salary,
        ",".join(response.job_tags) if response.job_tags else None,
        response.is_remote,
        response.is_full_time,
        response.is_part_time,
        response.is_contract,
        response.is_internship,
        (
            response.is_open_to_Nigerians
            if response.is_open_to_Nigerians is not None
            else None
        ),
        response.is_remote_anywhere,
        response.office_location,
        response.is_pay_monthly if response.is_pay_monthly is not None else None,
        response.is_pay_hourly if response.is_pay_hourly is not None else None,
        (
            response.is_open_to_relocation
            if response.is_open_to_relocation is not None
            else None
        ),
        response.application_deadline,
        response.experience_level.value if response.experience_level else None,
        response.education_requirements,
        ",".join(response.benefits) if response.benefits else None,
        ",".join(response.technologies) if response.technologies else None,
        response.working_hours,
        response.timezone,
        ",".join(response.languages) if response.languages else None,
        response.is_tech_job,
    ]
    logging.debug(f"Parsed data: {parsed_data}")
    return parsed_data


def build_db_object(existing_row, response):
    (
        source,
        scraped_region,
        vacancy_category,
        category,
        department,
        title,
        link,
        location,
        salary,
        commitment_type,
        type_,
        company_url,
        details,
        scraped_timestamp,
    ) = existing_row[1:15]
    return {
        # Base columns
        "source": source,
        "scraped_region": scraped_region,
        "vacancy_category": vacancy_category,
        "category": category,
        "department": department,
        "title": title,
        "link": link,
        "location": location,
        "salary": salary,
        "commitment_type": commitment_type,
        "type": type_,
        "company_url": company_url,
        "details": details,
        "scraped_timestamp": scraped_timestamp,
        # New headers from processing
        "llm_company_name": response.company.name if response.company else None,
        "llm_company_description": (
            response.company.description if response.company else None
        ),
        "llm_company_email": (
            response.company.contact_information.email
            if response.company and response.company.contact_information
            else None
        ),
        "llm_company_phone": (
            response.company.contact_information.phone
            if response.company and response.company.contact_information
            else None
        ),
        "llm_company_address": (
            response.company.contact_information.address
            if response.company and response.company.contact_information
            else None
        ),
        "llm_company_industry": (
            response.company.contact_information.industry
            if response.company and response.company.contact_information
            else None
        ),
        "llm_company_size": (
            response.company.contact_information.company_size
            if response.company and response.company.contact_information
            else None
        ),
        "llm_company_website": (
            response.company.contact_information.website
            if response.company and response.company.contact_information
            else None
        ),
        "llm_job_title": response.job_title,
        "llm_job_overview": response.job_overview,
        "llm_job_requirements": (
            ",".join(response.job_requirements) if response.job_requirements else None
        ),
        "llm_job_responsibilities": (
            ",".join(response.job_responsibilities)
            if response.job_responsibilities
            else None
        ),
        "llm_job_salary": response.job_salary,
        "llm_job_tags": (",".join(response.job_tags) if response.job_tags else None),
        "is_remote": response.is_remote,
        "is_full_time": response.is_full_time,
        "is_part_time": response.is_part_time,
        "is_contract": response.is_contract,
        "is_internship": response.is_internship,
        "is_open_to_nigerians": (
            response.is_open_to_Nigerians
            if response.is_open_to_Nigerians is not None
            else None
        ),
        "is_remote_anywhere": response.is_remote_anywhere,
        "office_location": response.office_location,
        "is_pay_monthly": (
            response.is_pay_monthly if response.is_pay_monthly is not None else None
        ),
        "is_pay_hourly": (
            response.is_pay_hourly if response.is_pay_hourly is not None else None
        ),
        "is_open_to_relocation": (
            response.is_open_to_relocation
            if response.is_open_to_relocation is not None
            else None
        ),
        "application_deadline": response.application_deadline,
        "experience_level": (
            response.experience_level.value if response.experience_level else None
        ),
        "education_requirements": response.education_requirements,
        "benefits": ",".join(response.benefits) if response.benefits else None,
        "technologies": (
            ",".join(response.technologies) if response.technologies else None
        ),
        "working_hours": response.working_hours,
        "timezone": response.timezone,
        "languages": (",".join(response.languages) if response.languages else None),
        "is_tech_job": response.is_tech_job,
    }


parsed_headers = [
    "llm_company_name",
    "llm_company_description",
    "llm_company_email",
    "llm_company_phone",
    "llm_company_address",
    "llm_company_industry",
    "llm_company_size",
    "llm_company_website",
    "llm_job_title",
    "llm_job_overview",
    "llm_job_requirements",
    "llm_job_responsibilities",
    "llm_job_salary",
    "llm_job_tags",
    "is_remote",
    "is_full_time",
    "is_part_time",
    "is_contract",
    "is_internship",
    "is_open_to_Nigerians",
    "is_remote_anywhere",
    "office_location",
    "is_pay_monthly",
    "is_pay_hourly",
    "is_open_to_relocation",
    "application_deadline",
    "experience_level",
    "education_requirements",
    "benefits",
    "technologies",
    "working_hours",
    "timezone",
    "languages",
    "is_tech_job",
]
