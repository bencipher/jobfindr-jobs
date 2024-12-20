# -*- coding: utf-8 -*-
import os
import csv
import asyncio
from time import time
from tqdm import tqdm
from asyncio import Semaphore
from typing import List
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
)

llm = ChatGroq(
    temperature=0, model_name="llama3-8b-8192", api_key=os.environ.get("GROQ_API_KEY")
)


pydantic_parser = PydanticOutputParser(pydantic_object=JobModel)
format_instructions = pydantic_parser.get_format_instructions()

prompt = PromptTemplate(
    input_variables=["html_content"],
    template=instruction,
    partial_variables={
        "format_instructions": pydantic_parser.get_format_instructions()
    },
)

model = prompt | llm | pydantic_parser
failed_insertions = []

class RateLimiter:
    window: int = 0  # Shared class variable

    def __init__(self, time_window: float, rate_limit: int):
        self.time_window = time_window
        self.rate_limit = rate_limit
        self.last_acquire_time = None

    async def acquire(self):
        now = time()
        if self.last_acquire_time:
            elapsed = now - self.last_acquire_time
            if RateLimiter.window >= self.rate_limit and elapsed < self.time_window:
                sleep_time = self.time_window - elapsed
                print(f"Rate limit reached. Sleeping for {sleep_time:.2f} seconds.")
                await asyncio.sleep(sleep_time)
                RateLimiter.window = 0  # Reset the window after sleeping

        RateLimiter.window += 1
        self.last_acquire_time = time()


@retry(
    stop=stop_after_attempt(5),
    wait=wait_chain(wait_fixed(80), wait_random_exponential(multiplier=1, max=60)),
)
async def process_job_listing_async(
    row: List[str], rate_limiter: RateLimiter, semaphore: Semaphore
) -> List[str]:

    html_content = row[13]
    print("about to classify")
    try:
        async with semaphore:
            await rate_limiter.acquire()
            response = await model.ainvoke({"html_content": html_content})
            if not response or not isinstance(response, JobModel):
                raise ValueError("Invalid or incomplete response from the LLM.")

        # I should find a design pattern that separates the persistence
        # method from scraping, maybe a strategy pattern I should be able
        # to choose either or both but with less coupling to the parser
        insert_into_supabase(build_db_object(row, response))
        return parse_response(row, response)
    except Exception as e:
        failed_insertions.append(row[7])
        print(f"Error processing row: {e}")
        return [""] * 33


async def main():
    limit = int(os.environ.get("RATE_LIMIT"))
    rate_limiter = RateLimiter(int(os.environ.get("TIME_WINDOW")), limit)
    size = int(os.environ.get("BATCH_SIZE"))
    print("Starting main function")
    with open(os.environ.get("INPUT_FILEPATH"), "r", encoding="utf-8") as infile:
        reader = csv.reader(infile)
        header = next(reader)
        print(f"Read header: {header}")
        rows = list(reader)
        print(f"Read {len(rows)} rows from CSV")
    print("Finished reading input CSV")
    new_header = header + parsed_headers

    print("Starting loop")
    # num_rows = 6
    # size = 2
    results = []
    num_rows = len(rows)
    for i in tqdm(range(0, num_rows, size), total=(num_rows + size - 1) // size):
        print(f"Processing batch {i}/{num_rows}")
        batch = rows[i : i + size]
        print(f"Batch size: {len(batch)} {batch=} {size=} {len(rows)=}")
        tasks = [
            asyncio.create_task(
                process_job_listing_async(row, rate_limiter, Semaphore(limit))
            )
            for row in batch
        ]
        try:
            response = await asyncio.gather(*tasks, return_exceptions=True)
            results += response
        except Exception as e:
            print(f"Error processing batch {i}/{num_rows}: {e}")
            continue  # or handle the error differently

        output_file_path = os.environ.get("OUTPUT_FILEPATH")
        file_exists = os.path.exists(output_file_path)
        print(f"Finished processing batch {i}/{num_rows}")
    with open(output_file_path, "a", newline="", encoding="utf-8") as outfile:
        print(f"Started writing to file: {output_file_path}")
        writer = csv.writer(outfile)
        if not file_exists or os.stat(output_file_path).st_size == 0:
            print("Writing header")
            writer.writerow(new_header)
        for row in results:
            print(f"Writing row: {row}")
            writer.writerow(row)
    print("Finished writing to file")
    print(f"Failed links \n{failed_insertions}")


if __name__ == "__main__":
    print("start process")
    asyncio.run(main())
    print("completed process")
