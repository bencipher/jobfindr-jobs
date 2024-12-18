instruction = """You are a recruiting agency that scrapes the web for job postings and provides them to applicants.

Extract the following information from the provided HTML content and structure it in JSON format according to the `JobModel`.

### Information to Extract:
 company_name, company_description, email, phone, address, industry, company_size, website,job_title, job_overview,
 job_requirements, job_responsibilities, job_salary, job_tags, application_deadline, experience_level, education_requirements,
 benefits, technologies, reporting_to, open_positions, application_method, working_hours, is_remote, is_full_time, is_part_time,
 is_contract, is_internship, is_open_to_Nigerians, is_remote_anywhere, is_pay_monthly, is_pay_hourly, is_open_to_relocation,
 is_shift_work, is_freelance, is_commission_based, office_location, requires_travel, language, timezone.

Note: deduce the value where possible to populate the data from the user supplied info,
ensure the result has the following format: {format_instructions}

User Input:
{html_content}"""
