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
    # Logging added to all methods
    def __init__(self, tpm, tpd):
        logging.debug(f"Initializing RateLimitManager with TPM: {tpm}, TPD: {tpd}")
        # self.tokens_used = 0
        self.total_session_token = 0
        self.last_use = time()
        self.tpm = tpm
        self.tpd = tpd
        self.lock = asyncio.Lock()
        self.token_usage_timestamps = deque()  # To track timestamps of token usage

    async def update_token_usage(self, tokens):
        logging.debug(f"Updating token usage with {tokens} tokens.")
        async with self.lock:
            current_time = time()
            self.total_session_token += tokens
            # self.tokens_used += tokens
            self.token_usage_timestamps.append(
                (current_time, tokens)
            )  # Store the timestamp and tokens used

            # Remove tokens that are older than 60 seconds
            while (
                self.token_usage_timestamps
                and self.token_usage_timestamps[0][0] < current_time - 60
            ):
                old_time, old_tokens = self.token_usage_timestamps.popleft()
                self.tokens_used -= (
                    old_tokens  # Subtract the tokens that are no longer in the window
                )

            self.last_use = current_time

    async def check_reset(self):
        logging.debug("Checking if token usage needs to be reset.")
        now = time()
        if now - self.last_use >= 24 * 3600:
            logging.info("Resetting token usage for the next day.")
            self.tokens_used = 0

    async def can_process(self, tokens):
        logging.debug(f"Checking if {tokens} tokens can be processed.")
        async with self.lock:
            await self.check_reset()
            if self.total_session_token + tokens >= self.tpd:
                logging.warning("Daily token limit exceeded.")
                return False
            # Calculate the sum of tokens used in the last minute
            tokens_in_last_minute = sum(tk for t, tk in self.token_usage_timestamps if time() - t < 60)
            logging.info(f"Token used in the past one minute is {tokens_in_last_minute}, adding extra {tokens} will {'exceed' if tokens_in_last_minute + tokens > self.tpm else 'not exceed'} limit")
            if tokens_in_last_minute + tokens > self.tpm:
                logging.warning("Minute token limit exceeded.")
                return False
            logging.debug(f"{tokens} can be processed")
            return True


@retry(
    retry=retry_if_exception_type(Exception),
    stop=stop_after_attempt(1),
    wait=wait_chain(wait_fixed(80), wait_random_exponential(multiplier=1, max=60)),
)
async def classify_listing(
    html_content: str, rate_limiter: RateLimitManager
) -> JobModel:
    logging.debug("Classify_listing called.")
    tokens_used = count_tokens(html_content)
    logging.debug(f"Tokens used: {tokens_used}")
    response_tokens = 1000
    break_time = False
    can_process = await rate_limiter.can_process(tokens_used + response_tokens)
    logging.debug(f"Can process: {can_process}, Break time: {break_time}")

    while (
        not await rate_limiter.can_process(tokens_used + response_tokens)
        and not break_time
    ):
        logging.debug("Waiting for rate limiter to allow processing.")
        await asyncio.sleep(35)
        break_time = True

    try:
        logging.info("Calling Model with Input")
        sleep(random.randint(5, 15))
        response = await model.ainvoke({"html_content": html_content})
        logging.debug(f"Model response: {response}")

        # Check if response is an instance of JobModel
        if not isinstance(response, JobModel):
            logging.error("Invalid response from LLM. Expected JobModel.")
            raise ValueError("Invalid or incomplete response from the LLM.")

        delay_duration = random.randint(5, 25)
        logging.debug(f"Random delay duration: {delay_duration} seconds.")
        await asyncio.sleep(delay_duration)

    except Exception as e:
        if hasattr(e, 'response') and e.response is not None and e.response.status == 429:
            retry_after = int(e.response.headers.get('Retry-After', 60))  # Default to 60 seconds if not present
            logging.warning(f"Rate limit exceeded. Retrying after {retry_after} seconds.")
            await asyncio.sleep(retry_after)
            return await classify_listing(html_content, rate_limiter)  # Retry the request
        else:
            logging.error(f"Error during classification: {e}")
            raise

    await rate_limiter.update_token_usage(tokens_used + response_tokens)
    return response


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

            # Use the mutex lock for database insertion
            async with db_lock:
                logging.debug("Sending to DB")
                insert_into_supabase(build_db_object(row, response), client)
                await asyncio.sleep(random.randint(2, 5))
                logging.debug("Data inserted into Supabase for {row[0]=}")

            return parse_response(row, response)
        except Exception as e:
            logging.error(f"Error processing row: {e} skipped")
            return [""] * 33


async def process_batch(batch, rate_limiter, done_urls):
    logging.debug("Processing a batch of data.")
    semaphore = asyncio.Semaphore(5)  # Adjust concurrency as needed
    tasks = []

    # Create tasks for each chunk
    for chunk in batch:
        currr = chunk[2:4]
        currr.append(chunk[7])
        if any(
            lang in chunk[13] for lang in os.environ.get("SKIPPED_LANG").split(",")
        ) or not re.match(r"^[\x00-\x7F]*$", chunk[13]):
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
    results = []
    with tqdm(total=len(tasks), desc="Gathering results") as pbar:
        for future in asyncio.as_completed(tasks):
            try:
                result = await future
                results.append(result)
            except Exception as e:
                logging.error(f"Error processing chunk: {e}")
            finally:
                pbar.update(1)  # Update progress bar for each completed task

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

    batch_size = 10  # Adjust batch size as needed (5 to 7, 50, 100)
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
        logging.info(f"Finished processing batch {i}/{num_rows}\n waiting for 10 secs")

        await asyncio.sleep(10)  # Wait for 1 minute before processing the next batch

    with open(output_file_path, "a", newline="", encoding="utf-8") as outfile:
        writer = csv.writer(outfile)
        file_exists = os.path.exists(output_file_path)
        if not file_exists or os.stat(output_file_path).st_size == 0:
            writer.writerow(new_header)
        writer.writerows(results)
    print("Finished writing to file")

if __name__ == "__main__":
    asyncio.run(main())
