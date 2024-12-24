import asyncio
import random
from time import time, sleep
from datetime import timedelta
from typing import List
import csv
import os
from tqdm import tqdm
from asyncio import Semaphore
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


def get_model(api_key: str, model_name: str):
    llm = ChatGroq(
        temperature=0,
        model_name=model_name,
        api_key=api_key,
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
    return model


api_keys = os.environ.get("API_KEY").split(",")
models_spec = {
    "gemma2-9b-it": {
        "rpm": 30,
        "tpd": 500_000,
        "tpm": 15000,
        "tokens_used": 0,
        "last_use": 0,
    },
    "llama3-8b-": {
        "rpm": 30,
        "tpd": 500_000,
        "tpm": 15000,
        "tokens_used": 0,
        "last_use": 0,
    },
    "mixtral-8x7b-32768": {
        "rpm": 30,
        "tpd": 500_000,
        "tpm": 5000,
        "tokens_used": 0,
        "last_use": 0,
    },
}


def initialize_api_model_hashmap(api_keys, models_spec):
    hashmap = {}
    for api_key in api_keys:
        for model_name, model_props in models_spec.items():
            hashmap[(api_key, model_name)] = {
                "tokens_used": 0,
                "last_use": 0,
                "last_minute_used": 0,
                "token_used_last_minute": 0,
                "cycle": 0,
                "reset_flag": False,
                "rpm": model_props["rpm"],
                "tpd": model_props["tpd"],
                "tpm": model_props["tpm"],
            }
    return hashmap


tokenizer = get_encoding("cl100k_base")
api_model_hashmap = initialize_api_model_hashmap(api_keys, models_spec)


class RateLimitManager:
    def __init__(self, api_model_hashmap):
        self.api_model_hashmap = api_model_hashmap
        self.keys_models = list(api_model_hashmap.keys())
        self.current_idx = 0
        self.lock = asyncio.Lock()

    async def get_current_pair(self):
        async with self.lock:
            return self.keys_models[self.current_idx]

    async def rotate_pair(self):
        async with self.lock:
            self.current_idx = (self.current_idx + 1) % len(self.keys_models)

    async def update_token_usage(self, api_key, model_name, tokens):
        async with self.lock:
            pair = (api_key, model_name)
            self.api_model_hashmap[pair]["tokens_used"] += tokens
            self.api_model_hashmap[pair]["last_use"] = time()

    async def check_reset(self):
        now = time()
        async with self.lock:
            for pair, data in self.api_model_hashmap.items():
                if now - data["last_use"] >= 24 * 3600:
                    data["tokens_used"] = 0
                    data["last_minute_used"] = 0
                    data["token_used_last_minute"] = 0
                    data["reset_flag"] = True
                    data["cycle"] += 1
                else:
                    data["reset_flag"] = False


def count_tokens(text: str) -> int:
    return len(tokenizer.encode(text))


@retry(
    retry=retry_if_exception_type(Exception),
    stop=stop_after_attempt(5),
    wait=wait_chain(wait_fixed(80), wait_random_exponential(multiplier=1, max=60)),
)
async def classify_listing(
    html_content: str, semaphore: asyncio.Semaphore, rate_limiter: RateLimitManager
) -> JobModel:
    logging.info("Starting classification for HTML content.")
    pairs_length = len(rate_limiter.keys_models)

    while True:
        await rate_limiter.check_reset()
        all_exhausted = True
        pairs_tried = 0

        while pairs_tried < pairs_length:
            api_key, model_name = await rate_limiter.get_current_pair()
            pair_data = rate_limiter.api_model_hashmap[(api_key, model_name)]
            tokens_used = count_tokens(html_content)
            response_tokens = 600

            async with rate_limiter.lock:  # Locking the critical section
                last_min_token_est = (
                    pair_data["token_used_last_minute"] + tokens_used + response_tokens
                )
                daily_token_est = (
                    pair_data["tokens_used"] + tokens_used + response_tokens
                )

                if daily_token_est >= pair_data["tpd"]:
                    logging.warning(
                        f"Token limit exceeded for {api_key} - {model_name}. Rotating pair."
                    )
                    await rate_limiter.rotate_pair()
                    pairs_tried += 1
                    continue

                elif (
                    last_min_token_est >= pair_data["tpm"]
                    and time() - pair_data["last_minute_used"] >= 60
                ):
                    await asyncio.sleep(60)  # Use await for async sleep
                    pair_data["token_used_last_minute"] = 0
                    continue
                else:
                    all_exhausted = False
                    break

        if not all_exhausted:
            model = get_model(api_key, model_name)
            async with semaphore:
                try:
                    response = await model.ainvoke({"html_content": html_content})
                    logging.info("Classification successful.")
                    delay_duration = random.randint(2, 5)
                    logging.info(
                        f"Introducing a random delay of {delay_duration} seconds."
                    )
                    await asyncio.sleep(delay_duration)
                    if not response or not isinstance(response, JobModel):
                        raise ValueError("Invalid or incomplete response from the LLM.")
                except Exception as e:
                    logging.error(f"Error during classification: {e}")
                    if "rate_limit_exceeded" in str(e):
                        retry_after = extract_retry_time(str(e))
                        logging.info(
                            f"Rate limit exceeded. Retrying after {retry_after} seconds."
                        )
                        await asyncio.sleep(retry_after)
                        continue
                    elif "Limit 500000" in str(e):
                        logging.error(
                            f"Rate limit exceeded for the day for {model_name}"
                        )
                        pair_data["tpd"] = 500_000
                        raise
                    else:
                        raise

            await rate_limiter.update_token_usage(
                api_key, model_name, tokens_used + response_tokens
            )
            return response
        else:
            # All pairs are exhausted; wait for the earliest reset time
            earliest_reset_time = float("inf")
            current_time = time()
            for pair, data in rate_limiter.api_model_hashmap.items():
                reset_time = data["last_use"] + 24 * 3600
                if reset_time < earliest_reset_time:
                    earliest_reset_time = reset_time

            time_to_wait = earliest_reset_time - current_time
            if time_to_wait > 0:
                logging.info(
                    f"All pairs exhausted. Waiting for {timedelta(seconds=time_to_wait)} until the earliest reset."
                )
                sleep(time_to_wait)
            else:
                await rate_limiter.check_reset()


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
        print(f"Failed to extract retry time: {e}")
        return 60


async def process_job_listing_async(
    row: List[str], rate_limiter: RateLimitManager, semaphore: Semaphore
) -> List[str]:
    logging.info(f"Processing job listing with ID: {row[0]}")
    html_content = row[13]
    try:
        response = await classify_listing(html_content, semaphore, rate_limiter)
        if not response or not isinstance(response, JobModel):
            raise ValueError("Invalid or incomplete response from the LLM.")
        insert_into_supabase(build_db_object(row, response))
        return parse_response(row, response)
    except Exception as e:
        print(f"Error processing row: {e}")
        return [""] * 33


async def main():
    rate_limiter = RateLimitManager(api_model_hashmap)
    output_file_path = os.environ.get("OUTPUT_FILEPATH")
    input_file_path = os.environ.get("INPUT_FILEPATH")
    with open(input_file_path, "r", encoding="utf-8") as infile:
        reader = csv.reader(infile)
        header = next(reader)
        rows = list(reader)
    new_header = header + parsed_headers

    size = int(os.environ.get("BATCH_SIZE"))
    limit = int(os.environ.get("RATE_LIMIT"))
    results = []
    num_rows = len(rows)

    for i in tqdm(range(0, num_rows, size), total=(num_rows + size - 1) // size):
        batch = rows[i : i + size]
        semaphore = Semaphore(limit)
        tasks = [
            asyncio.create_task(process_job_listing_async(row, rate_limiter, semaphore))
            for row in batch
        ]
        try:
            response = await asyncio.gather(*tasks, return_exceptions=True)
            results += response
        except Exception as e:
            print(f"Error processing batch {i}/{num_rows}: {e}")
            continue
        print(f"Finished processing batch {i}/{num_rows}")

    with open(output_file_path, "a", newline="", encoding="utf-8") as outfile:
        writer = csv.writer(outfile)
        file_exists = os.path.exists(output_file_path)
        if not file_exists or os.stat(output_file_path).st_size == 0:
            writer.writerow(new_header)
        writer.writerows(results)
    print("Finished writing to file")


if __name__ == "__main__":
    asyncio.run(main())
