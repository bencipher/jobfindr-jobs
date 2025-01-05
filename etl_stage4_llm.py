import asyncio
import random
from time import time, sleep
from datetime import timedelta
from typing import List
import csv
import os
from langchain_openai import ChatOpenAI
from pydantic import ValidationError
from supabase import Client
from tqdm import tqdm
from db import connect_to_supabase, get_jobs_urls, insert_into_supabase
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
from collections import deque
import re


# Configure logging
logging.basicConfig(
    level=logging.DEBUG,  # Changed to DEBUG for more detailed logs
    format="%(asctime)s - %(levelname)s - %(message)s",
)

load_dotenv()
client: Client = connect_to_supabase()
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

tokenizer = get_encoding("cl100k_base")
db_lock = asyncio.Lock()
model_lock = asyncio.Lock()

def count_tokens(text: str) -> int:
    return len(tokenizer.encode(text))


class RateLimitManager:
    def __init__(self, tpm, tpd):
        logging.debug(f"Initializing RateLimitManager with TPM: {tpm}, TPD: {tpd}")
        self.total_session_token = 0
        self.last_use = time()
        self.tpm = tpm
        self.tpd = tpd
        self.lock = asyncio.Lock()
        self.token_usage_timestamps = deque()  # To track timestamps of token usage

    async def update_token_usage(self, tokens):
        """
        Update token usage and ensure tokens are within the sliding window.
        """
        logging.debug(f"Updating token usage with {tokens} tokens.")
        async with self.lock:
            current_time = time()
            self.total_session_token += tokens
            self.token_usage_timestamps.append((current_time, tokens))

            # Remove tokens that are outside the 60-second window
            while (
                self.token_usage_timestamps
                and self.token_usage_timestamps[0][0] < current_time - 60
            ):
                self.token_usage_timestamps.popleft()

            self.last_use = current_time

    async def check_reset(self):
        """
        Reset daily token usage if a new day has started.
        """
        logging.debug("Checking if token usage needs to be reset.")
        now = time()
        if now - self.last_use >= 24 * 3600:
            logging.info("Resetting token usage for the next day.")
            self.total_session_token = 0

    async def can_process(self, tokens):
        """
        Check if the given number of tokens can be processed.
        """
        logging.debug(f"Checking if {tokens} tokens can be processed.")
        async with self.lock:
            await self.check_reset()
            if self.total_session_token + tokens >= self.tpd:
                logging.warning("Daily token limit exceeded.")
                raise SystemExit("Daily token limit exceeded, terminating script.")
                # return False

            # Calculate tokens used within the last minute
            current_time = time()
            tokens_in_last_minute = sum(
                tk for t, tk in self.token_usage_timestamps if current_time - t < 60
            )

            logging.info(
                f"Tokens used in the past minute: {tokens_in_last_minute}, "
                f"adding {tokens} will {'exceed' if tokens_in_last_minute + tokens > self.tpm else 'not exceed'} limit."
            )

            if tokens_in_last_minute + tokens > self.tpm:
                logging.warning("Minute token limit exceeded.")
                return False

            logging.debug(f"{tokens} tokens can be processed.")
            return True


@retry(
    retry=retry_if_exception_type(Exception),
    stop=stop_after_attempt(3),
    wait=wait_random_exponential(multiplier=1, max=60),
)
async def classify_listing(
    html_content: str, rate_limiter: RateLimitManager
) -> JobModel:
    tokens_used = count_tokens(html_content)
    response_tokens = 1000

    # Wait for rate-limiting to allow processing
    while not await rate_limiter.can_process(tokens_used + response_tokens):
        await asyncio.sleep(30)  # Fixed backoff

    try:
        logging.info("Calling model with input.")
        await asyncio.sleep(10)  # Replace blocking sleep
        response = await model.ainvoke({"html_content": html_content})

        if not isinstance(response, JobModel):
            raise ValueError("Invalid response from LLM.")

        await asyncio.sleep(5)  # Optional fixed delay
        await rate_limiter.update_token_usage(tokens_used + response_tokens)
        return response

    except Exception as e:
        if (
            hasattr(e, "response")
            and e.response is not None
            and e.response.status == 429
        ):
            retry_after = int(e.response.headers.get("Retry-After", 60))
            logging.warning(f"Rate limit exceeded. Retrying after {retry_after} seconds.")
            await asyncio.sleep(retry_after)
            raise
        if "limit 500000" in str(e):
            logging.error("Daily token limit of 500000 exceeded, terminating script.")
            raise SystemExit("Daily token limit exceeded, terminating script.")
        logging.error(f"Error during classification: {e}")
        raise


async def process_job_listing_async(
    row: List[str], rate_limiter: RateLimitManager, semaphore: asyncio.Semaphore
) -> List[str]:
    logging.debug(f"Processing job listing ID: {row[0]}")
    html_content = f"{row[13]}\n{row[6]}\n{row[8]}\n{row[12]}"
    async with semaphore:
        try:
            async with model_lock:
                response = await classify_listing(html_content, rate_limiter)
                if not response or not isinstance(response, JobModel):
                    raise ValueError("Invalid or incomplete response from the LLM.")

                logging.debug(f"Classification completed for {row[0]=}")

            return parse_response(row, response), build_db_object(row, response)
        except Exception as e:
            logging.error(f"Error processing row: {e} skipped")
            return [""] * 33


async def process_batch(batch, rate_limiter, done_urls):
    logging.debug("Processing a batch of data.")
    semaphore = asyncio.Semaphore(3)  # Adjust concurrency as needed
    tasks = []
    bulk_buffer = []
    # Create tasks for each chunk
    for chunk in batch:
        currr = chunk[0:1] + [chunk[6:8]]
        if (
            sum(
                1
                for c in chunk[13]
                if "\u0600" <= c <= "\u06FF" or "\u4E00" <= c <= "\u9FFF"
            )
            > 200
        ):
            logging.debug(f"Skipping non-English content in chunk: {currr}")
            continue
        if chunk[7] in done_urls:
            logging.debug(f"{currr} - already processed before and is in the db")
            continue
        logging.debug(f"Creating task for chunk: {currr=}")
        tasks.append(
            asyncio.create_task(
                process_job_listing_async(chunk, rate_limiter, semaphore)
            )
        )

    # Use tqdm to track the progress of gathering results
    # Process the tasks concurrently

    results = await asyncio.gather(*tasks, return_exceptions=True)

    # Collect successful results for bulk insertion
    for result in results:
        if isinstance(result, tuple) and len(result) == 2:
            _, parsed_result = result
            if isinstance(parsed_result, dict):  # Only collect valid rows for insertion
                bulk_buffer.append(parsed_result)
        else:
            logging.error(f"Unexpected result format: {result}")

    async with db_lock:
        if results:
            insert_into_supabase(bulk_buffer, client)
    logging.debug(f"Chunk processing results done")
    return results


async def main():
    tpm = int(os.environ.get("TPM"))
    tpd = int(os.environ.get("TPD"))
    rate_limiter = RateLimitManager(tpm, tpd)
    output_file_path = os.environ.get("OUTPUT_FILEPATH")
    input_file_path = os.environ.get("INPUT_FILEPATH")
    START_ROW = int(os.environ.get("START_ROW", 1250))

    if not os.path.exists(input_file_path):
        logging.error(f"Input file not found: {input_file_path}")
        return

    with open(input_file_path, "r", encoding="utf-8") as infile:
        reader = csv.reader(infile)
        header = next(reader)
        rows = list(reader)
    new_header = header + parsed_headers

    batch_size = 5  # Adjust batch size as needed (5 to 7, 50, 100)
    num_rows = len(rows)
    results = []
    done_urls = get_jobs_urls(client)
    print(done_urls, len(done_urls))
    # import sys

    # sys.exit()
    for i in tqdm(
        range(START_ROW, num_rows, batch_size),
        total=(num_rows + batch_size - 1) // batch_size,
    ):
        batch = rows[i : i + batch_size]
        batch_results = await process_batch(batch, rate_limiter, done_urls)
        results.extend(batch_results)
        if batch_results:
            logging.info(
                f"Finished processing batch {i}/{num_rows}\n waiting for 60 secs"
            )
            await asyncio.sleep(
                60
            )  # Wait for 1 minute before processing the next batch

    with open(output_file_path, "a", newline="", encoding="utf-8") as outfile:
        writer = csv.writer(outfile)
        file_exists = os.path.exists(output_file_path)
        if not file_exists or os.stat(output_file_path).st_size == 0:
            writer.writerow(new_header)
        writer.writerows(results)
    print("Finished writing to file")

if __name__ == "__main__":
    asyncio.run(main())
