import os
from dotenv import load_dotenv
from langchain.output_parsers import PydanticOutputParser
from langchain_core.prompts import PromptTemplate
from db import connect_to_supabase
from supabase import Client


from llm_init import llm
from models import JobModel
from templates import instruction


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
