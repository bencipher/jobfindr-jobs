import os
from dotenv import load_dotenv
from langchain.output_parsers import PydanticOutputParser
from langchain_core.prompts import PromptTemplate
from db import connect_to_supabase
from supabase import Client
from etl_stage4_llm import API_KEY, MODEL_NAME


from langchain_groq import ChatGroq

from models import JobModel
from templates import instruction

load_dotenv()
API_KEY = os.environ.get("GROQ_API_KEY")
MODEL_NAME = os.environ.get("MODEL_NAME")

if not API_KEY or not MODEL_NAME:
    raise EnvironmentError(
        "GROQ_API_KEY and MODEL_NAME must be set in environment variables."
    )

llm = ChatGroq(
    temperature=0,
    model_name=MODEL_NAME,
    api_key=API_KEY,
)
client: Client = connect_to_supabase()
# llm = ChatOpenAI(model="gpt-4o-mini", api_key=os.environ.get("OPENAI_APIKEY"))
pydantic_parser = PydanticOutputParser(pydantic_object=JobModel)
prompt = PromptTemplate(
    input_variables=["html_content"],
    template=instruction,
    partial_variables={
        "format_instructions": pydantic_parser.get_format_instructions()
    },
)
model = prompt | llm | pydantic_parser
