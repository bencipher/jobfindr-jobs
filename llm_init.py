import os
from dotenv import load_dotenv

load_dotenv()

from langchain_groq import ChatGroq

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
