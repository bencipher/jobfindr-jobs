import asyncio
import random
from time import time, sleep
from datetime import timedelta
from typing import List
import csv
import os
from pydantic import ValidationError
from tqdm import tqdm
from db import insert_into_supabase
from models import JobModel
from parser import build_db_object, parse_response, parsed_headers
from templates import instruction
from langchain_core.prompts import PromptTemplate
from langchain_groq import ChatGroq
from langchain.output_parsers import PydanticOutputParser
from tenacity import (
    retry,
    stop_after_attempt,
    wait_random_exponential,
    wait_chain,
    wait_fixed,
    retry_if_exception_type,
)
from tiktoken import get_encoding
from dotenv import load_dotenv
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)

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

pydantic_parser = PydanticOutputParser(pydantic_object=JobModel)

prompt = PromptTemplate(
    input_variables=["html_content"],
    template=instruction,
    partial_variables={
        "format_instructions": pydantic_parser.get_format_instructions()
    },
)

model = prompt | llm | pydantic_parser

tokenizer = get_encoding("cl100k_base")

class RateLimitManager:

    def __init__(self, tpm, tpd):
        self.tokens_used = 0
        self.last_use = time()
        self.tokens_used_last_minute = 0
        self.last_minute_used = time()
        self.tpm = tpm
        self.tpd = tpd
        self.lock = asyncio.Lock()

    async def update_token_usage(self, tokens):
        async with self.lock:
            now = time()
            self.tokens_used += tokens
            self.tokens_used_last_minute += tokens
            self.last_use = now
            self.last_minute_used = now

    async def check_reset(self):
        async with self.lock:
            now = time()
            if now - self.last_use >= 24 * 3600:
                self.tokens_used = 0
                self.tokens_used_last_minute = 0

    async def can_process(self, tokens):
        async with self.lock:
            now = time()
            await self.check_reset()
            if self.tokens_used + tokens >= self.tpd:
                logging.warning("Daily token limit exceeded. Waiting for 24 hours.")
                sleep_time = 24 * 3600 - (now - self.last_use)
                logging.info(
                    f"Waiting for {timedelta(seconds=sleep_time)} until the next day."
                )
                await asyncio.sleep(sleep_time)
                return False
            if self.tokens_used_last_minute + tokens >= self.tpm:
                logging.warning("Minute token limit exceeded. Waiting for 60 seconds.")
                await asyncio.sleep(60)
                self.tokens_used_last_minute = 0
                return False
            return True


def count_tokens(text: str) -> int:
    return len(tokenizer.encode(text))


@retry(
    retry=retry_if_exception_type(Exception),
    stop=stop_after_attempt(3),
    wait=wait_chain(wait_fixed(80), wait_random_exponential(multiplier=1, max=60)),
)
async def classify_listing(
    html_content: str, rate_limiter: RateLimitManager
) -> JobModel:
    logging.info("Starting classification for HTML content.")
    tokens_used = count_tokens(html_content)
    response_tokens = 600

    while not await rate_limiter.can_process(tokens_used + response_tokens):
        logging.warning("Waiting for available tokens.")
        await asyncio.sleep(10)

    try:
        response = await model.ainvoke({"html_content": html_content})
        logging.info("Classification successful.")
        delay_duration = random.randint(2, 5)
        logging.info(f"Introducing a random delay of {delay_duration} seconds.")
        await asyncio.sleep(delay_duration)
        if not response or not isinstance(response, JobModel):
            raise ValueError("Invalid or incomplete response from the LLM.")
    except ValidationError as ve:
        logging.error(f"Pydantic validation error: {ve.errors()}")
        raise ValueError("Invalid or incomplete response from the LLM.") from ve
    except Exception as e:
        logging.error(f"Error during classification: {e}")
        if "rate_limit_exceeded" in str(e):
            retry_after = extract_retry_time(str(e))
            logging.info(f"Rate limit exceeded. Retrying after {retry_after} seconds.")
            await asyncio.sleep(retry_after)
            raise
        elif "Limit 500000" in str(e):
            logging.error(f"Rate limit exceeded for the day for {MODEL_NAME}")
            raise
        else:
            raise

    await rate_limiter.update_token_usage(tokens_used + response_tokens)
    return response


def extract_retry_time(error_message: str) -> int:
    try:
        import re

        match = re.search(
            r"try again in (?:(\d+)h)?(?:(\d+)m)?(?:(\d+\.\d+)s)", error_message
        )
        if match:
            hours = int(match.group(1)) if match.group(1) else 0
            minutes = int(match.group(2)) if match.group(2) else 0
            seconds = float(match.group(3)) if match.group(3) else 0.0
            return int(hours * 3600 + minutes * 60 + seconds)
        return 60  # Default retry time
    except Exception as e:
        logging.error(f"Failed to extract retry time: {e}")
        return 60


async def process_job_listing_async(
    row: List[str], rate_limiter: RateLimitManager, semaphore: asyncio.Semaphore
) -> List[str]:
    logging.info(f"Processing job listing with ID: {row[0]}")
    html_content = row[13]
    async with semaphore:
        try:
            response = await classify_listing(html_content, rate_limiter)
            if not response or not isinstance(response, JobModel):
                raise ValueError("Invalid or incomplete response from the LLM.")
            insert_into_supabase(build_db_object(row, response))
            return parse_response(row, response)
        except Exception as e:
            logging.error(f"Error processing row: {e}")
            return [""] * 33


async def process_chunk(chunk: List[List[str]], rate_limiter: RateLimitManager):
    semaphore = asyncio.Semaphore(5)  # Allow up to 5 concurrent tasks within a chunk
    tasks = [
        asyncio.create_task(process_job_listing_async(row, rate_limiter, semaphore))
        for row in chunk
    ]
    results = await asyncio.gather(*tasks, return_exceptions=True)
    return results


async def process_batch(batch: List[List[str]], rate_limiter: RateLimitManager):
    chunk_size = 5  # Process 5 tasks at a time
    for i in range(0, len(batch), chunk_size):
        chunk = batch[i : i + chunk_size]
        chunk_results = await process_chunk(chunk, rate_limiter)
        logging.info(f"Finished processing chunk {i//chunk_size + 1} of batch")
        await asyncio.sleep(10)  # Wait for 10 seconds after processing each chunk


async def main():
    tpm = 15000  # Tokens per minute
    tpd = 500000  # Tokens per day
    rate_limiter = RateLimitManager(tpm, tpd)
    output_file_path = os.environ.get("OUTPUT_FILEPATH")
    input_file_path = os.environ.get("INPUT_FILEPATH")
    START_ROW = int(os.environ.get("START_ROW", 0))

    if not os.path.exists(input_file_path):
        logging.error(f"Input file not found: {input_file_path}")
        return

    with open(input_file_path, "r", encoding="utf-8") as infile:
        reader = csv.reader(infile)
        header = next(reader)
        rows = list(reader)
    new_header = header + parsed_headers

    batch_size = 50  # Adjust batch size as needed (5 to 7, 50, 100)
    num_rows = len(rows)
    results = []

    for i in tqdm(
        range(START_ROW, num_rows, batch_size),
        total=(num_rows + batch_size - 1) // batch_size,
    ):
        batch = rows[i : i + batch_size]
        batch_results = await process_batch(batch, rate_limiter)
        results.extend(batch_results)
        logging.info(f"Finished processing batch {i}/{num_rows}\n waiting for a minute")

        await asyncio.sleep(60)  # Wait for 1 minute before processing the next batch

    with open(output_file_path, "a", newline="", encoding="utf-8") as outfile:
        writer = csv.writer(outfile)
        file_exists = os.path.exists(output_file_path)
        if not file_exists or os.stat(output_file_path).st_size == 0:
            writer.writerow(new_header)
        writer.writerows(results)
    print("Finished writing to file")

if __name__ == "__main__":
    asyncio.run(main())
