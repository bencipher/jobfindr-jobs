from enum import Enum
from typing import List, Optional, Any
from pydantic import BaseModel, Field, field_validator
from llm_init import llm

class ExperienceLevel(Enum):
    INTERN = "Intern"
    ENTRY = "Entry"
    INTERMEDIATE = "Intermediate"
    MIDDLE = "Middle"
    UPPER_MIDDLE = "Middle to Senior"
    SENIOR = "Senior"
    EXECUTIVE = "Executive"
    OTHER = "Other"


class CompanyContactInformation(BaseModel):
    email: Optional[str] = Field(
        None, description="Contact email of the company, if available."
    )
    phone: Optional[str] = Field(
        None, description="Phone number info obtainable from the job vacancy."
    )
    address: Optional[str] = Field(
        None, description="Physical address or location of the company, if available."
    )
    industry: Optional[str] = Field(
        None, description="Classification of the industry the job belongs in."
    )
    company_size: Optional[str] = Field(
        None, description="The size of the company (e.g., '500+ employees')."
    )
    website: Optional[str] = Field(None, description="The company's official website.")


class Company(BaseModel):
    name: str = Field(None, description="Name of the company, if mentioned.")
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
    job_title: str = Field(..., description="The title of the job position.")
    job_overview: Optional[str] = Field(None, description="Summary of the job details.")
    job_requirements: List[str] = Field(
        ..., description="List of key job requirements or qualifications."
    )
    job_responsibilities: Optional[List[str]] = Field(
        None, description="List of primary responsibilities for the role."
    )
    job_salary: Optional[str] = Field(
        None, description="Salary information, if provided."
    )
    job_tags: Optional[List[str]] = Field(
        None,
        description="List of tags related to the job (e.g., 'Engineering', 'Remote').",
    )
    is_remote: Optional[bool] = Field(
        None, description="Can the job be classified as remote."
    )
    is_full_time: Optional[bool] = Field(
        None, description="Can the job be classified as full-time."
    )
    is_part_time: Optional[bool] = Field(
        None, description="Can the job be classified as part-time."
    )
    is_contract: Optional[bool] = Field(
        None, description="Can the job be classified as a contract role."
    )
    is_internship: Optional[bool] = Field(
        None, description="Can the job be classified as an internship."
    )
    is_open_to_Nigerians: Optional[bool] = Field(
        None, description="Boolean indicating if Nigerians can apply."
    )
    is_remote_anywhere: Optional[bool] = Field(
        None, description="Can the job be done from anywhere."
    )
    office_location: Optional[str] = Field(
        None, description="Info about job physical location or reporting office."
    )
    is_pay_monthly: Optional[bool] = Field(
        None, description="Is the job payment monthly."
    )
    is_pay_hourly: Optional[bool] = Field(
        None, description="Is the job payment hourly."
    )
    is_open_to_relocation: Optional[bool] = Field(
        None, description="Does the job support relocation."
    )
    application_deadline: Optional[str] = Field(
        None, description="Deadline for submitting job applications."
    )
    experience_level: Optional[ExperienceLevel] = Field(
        None,
        description="Required experience level for the job, allowed values in example.",
        example=[
            "Intern",
            "Entry",
            "Middle",
            "Senior",
            "Executive",
            "Middle to Senior",
        ],
    )

    @field_validator("experience_level", mode="before")
    def validate_experience_level(cls, value) -> Optional[ExperienceLevel]:
        try:
            if isinstance(value, ExperienceLevel):
                return value
            elif isinstance(value, str):
                from langchain.prompts import PromptTemplate
                from langchain_core.output_parsers import StrOutputParser

                # Template to classify experience level into exactly one option
                template = """You are a helpful assistant.
                Classify the given information into exactly one of the following experience levels:
                Intern, Entry, Middle, Senior, Executive, Middle to Senior.
                Return only the classification without any additional text or explanation.
                Information: {info}
                Your Answer:"""

                prompt = PromptTemplate.from_template(template)
                model = prompt | llm | StrOutputParser()
                value = model.invoke({"info": value})
                return value
            else:
                raise ValueError
        except ValueError:
            raise ValueError(
                "Experience level must be an instance of ExperienceLevel enum or a string."
            )

    education_requirements: Optional[List[str]] = Field(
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
    timezone: Optional[List[str]] = Field(
        None, description="Timezone information specified or inferred."
    )
    languages: Optional[List[str]] = Field(
        None, description="Languages specified or inferred for the job."
    )
    is_tech_job: Optional[bool] = Field(
        None, description="Determine if the job can be classified as a tech job or not"
    )

    @field_validator("languages", mode="before")
    def validate_languages(cls, value) -> Optional[List[str]]:
        return cls.validate_list_or_string(value, "languages")

    @field_validator("education_requirements", mode="before")
    def validate_education_requirements(cls, value) -> Optional[List[str]]:
        return cls.validate_list_or_string(value, "education_requirements")

    @field_validator("office_location", mode="before")
    def validate_office_location(cls, value) -> Optional[str]:
        try:
            if isinstance(value, str):
                return value.strip()
            elif isinstance(value, list):
                if not all(isinstance(v, str) for v in value):
                    raise ValueError(
                        "All elements in the 'office_location' list must be strings."
                    )
                return " ".join(v.strip() for v in value)
            else:
                raise TypeError(
                    "The 'office_location' field must be a string or a list of strings."
                )
        except TypeError as e:
            return None

    @field_validator("job_requirements", mode="before")
    def validate_job_requirements(cls, value) -> List[str]:
        return cls.validate_list_or_string(value, "job_requirements") or []

    @field_validator("benefits", mode="before")
    def validate_benefits(cls, value) -> Optional[List[str]]:
        return cls.validate_list_or_string(value, "benefits")

    @field_validator("technologies", mode="before")
    def validate_technologies(cls, value) -> Optional[List[str]]:
        return cls.validate_list_or_string(value, "technologies")

    @field_validator("timezone", mode="before")
    def validate_timezone(cls, value) -> Optional[List[str]]:
        return cls.validate_list_or_string(value, "timezone")

    @field_validator("job_tags", mode="before")
    def validate_job_tags(cls, value) -> Optional[List[str]]:
        return cls.validate_list_or_string(value, "job_tags")

    @field_validator("working_hours", mode="before")
    def validate_working_hours(cls, value) -> Optional[str]:
        if isinstance(value, str):
            return value.strip()
        elif value is None:
            return None
        else:
            raise ValueError("The 'working_hours' field must be a string.")

    @field_validator("application_deadline", mode="before")
    def validate_application_deadline(cls, value) -> Optional[str]:
        if isinstance(value, str):
            return value.strip()
        elif value is None:
            return None
        else:
            raise ValueError("The 'application_deadline' field must be a string.")

    @field_validator("job_salary", mode="before")
    def validate_job_salary(cls, value) -> Optional[str]:
        if isinstance(value, list):
            return [str(v) for v in value if isinstance(v, (str, int, float))]
        elif isinstance(value, dict):
            return ", ".join(f"{k}: {v}" for k, v in value.items())
        elif isinstance(value, str):
            return value.strip()
        elif value is None:
            return None
        else:
            raise ValueError(
                "The 'job_salary' field must be a string, list, or dictionary."
            )

    @classmethod
    def validate_list_or_string(
        cls, value: Any, field_name: str
    ) -> Optional[List[str]]:
        try:
            if isinstance(value, list):
                return [v.strip() for v in value if isinstance(v, str) and v.strip()]
            elif isinstance(value, str):
                return [v.strip() for v in value.split(",") if v.strip()]
            elif value is None:
                return None
            else:
                raise ValueError(f"{field_name} must be a string or a list of strings.")
        except Exception as e:
            raise ValueError(f"Error processing {field_name}: {str(e)}")
