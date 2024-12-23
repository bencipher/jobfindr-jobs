from enum import Enum
from typing import List, Optional, Any, Dict
from pydantic import BaseModel, Field


class ExperienceLevel(Enum):
    INTERN = "Intern"
    ENTRY = "Entry"
    MIDDLE = "Middle"
    SENIOR = "Senior"
    EXECUTIVE = "Executive"


class CompanyContactInformation(BaseModel):
    email: Optional[str] = Field(
        None, description="Contact email of the company, if available."
    )
    phone: Optional[str] = Field(
        None, description="Contact phone number of the company, if available."
    )
    address: Optional[str] = Field(
        None, description="Physical address of the company, if available."
    )
    industry: Optional[str] = Field(
        None, description="Industry or sector the company operates in."
    )
    company_size: Optional[str] = Field(
        None, description="The size of the company (e.g., '500+ employees')."
    )
    website: Optional[str] = Field(None, description="The company's official website.")


class Company(BaseModel):
    name: Optional[str] = Field(None, description="Name of the company, if mentioned.")
    description: Optional[str] = Field(
        None, description="Brief description of the company, if available."
    )
    contact_information: Optional[CompanyContactInformation] = Field(
        None,
        description="An instance of CompanyContactInformation containing the company's contact details.",
    )


class JobModel(BaseModel):
    company: Optional[Company] = Field(
        None, description="An instance of Company containing company-related details."
    )
    job_title: str = Field(
        ..., description="The title of the job position."
    )  # Required field
    job_overview: Optional[str] = Field(
        None, description="Paragraph summarizing the job overview."
    )
    job_requirements: List[str] = Field(
        ..., description="List of key job requirements or qualifications."
    )  # Required field
    job_responsibilities: List[str] = Field(
        ..., description="List of primary responsibilities for the role."
    )  # Required field

    job_salary: Optional[str] = Field(
        None, description="Salary information, if provided."
    )
    job_tags: Optional[List[str]] = Field(
        None,
        description="List of tags related to the job (e.g., 'Engineering', 'Remote').",
    )
    is_remote: Optional[bool] = Field(
        None, description="Boolean indicating if the job is remote."
    )
    is_full_time: Optional[bool] = Field(
        None, description="Boolean indicating if the job is full-time."
    )
    is_part_time: Optional[bool] = Field(
        None, description="Boolean indicating if the job is part-time."
    )
    is_contract: Optional[bool] = Field(
        None, description="Boolean indicating if the job is a contract role."
    )
    is_internship: Optional[bool] = Field(
        None, description="Boolean indicating if the job is an internship."
    )
    is_open_to_Nigerians: Optional[bool] = Field(
        None, description="Boolean indicating if Nigerians can apply."
    )
    is_remote_anywhere: Optional[bool] = Field(
        None, description="Boolean indicating if the job can be done from anywhere."
    )
    office_location: Optional[str] = Field(
        None, description="Physical location of the office, if applicable."
    )
    is_pay_monthly: Optional[bool] = Field(
        None, description="Boolean indicating if the payment is monthly."
    )
    is_pay_hourly: Optional[bool] = Field(
        None, description="Boolean indicating if the payment is hourly."
    )
    is_open_to_relocation: Optional[bool] = Field(
        None, description="Boolean indicating if the job supports relocation."
    )
    application_deadline: Optional[str] = Field(
        None, description="Deadline for submitting job applications."
    )
    experience_level: Optional[ExperienceLevel] = Field(
        None,
        description="Required experience level for the job.",
        example=["Intern", "Entry", "Middle", "Senior", "Executive"],
    )
    education_requirements: Optional[str] = Field(
        None, description="Educational qualifications required for the role."
    )
    benefits: Optional[List[str]] = Field(
        None, description="Benefits or perks offered by the company."
    )
    technologies: Optional[List[str]] = Field(
        None, description="List of required technologies or tools."
    )
    working_hours: Optional[str] = Field(
        None, description="Details about working hours for the job."
    )
    timezone: Optional[str] = Field(
        None, description="Timezone information for the job."
    )
    languages: Optional[List[str]] = Field(
        None, description="Languages required for the job."
    )
