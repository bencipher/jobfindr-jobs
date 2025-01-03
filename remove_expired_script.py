import aiohttp
import asyncio
from supabase import create_client, Client
from typing import List, Dict
from dotenv import load_dotenv
import os
import logging  # Add logging import

# Configure logging
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)

load_dotenv()


class Config:
    """
    Configurable settings for sources and their matching conditions.
    """

    SOURCES_TO_UPDATE = ["lever", "greenhouse", "breezy"]
    CRON_INTERVAL_DAYS = 4


class SupabaseClient:
    """
    Handles database interactions with Supabase.
    """

    def __init__(self, supabase_url: str, supabase_key: str):
        self.client: Client = create_client(supabase_url, supabase_key)

    async def fetch_jobs(self) -> List[Dict]:
        """
        Fetch all jobs from the database asynchronously.
        Returns:
            List of job objects.
        """
        logging.info("Fetching jobs from Supabase.")  # Log when fetching jobs
        # Supabase client doesn't support async, so wrap it in an executor
        loop = asyncio.get_event_loop()
        response = await loop.run_in_executor(
            None, self.client.table("job_listings").select("*").execute
        )
        return response.data

    async def update_job_status(self, job_id: int, is_active: bool):
        """
        Update the is_active status of a job asynchronously.
        Args:
            job_id: ID of the job to update.
            is_active: Boolean to set the job's active status.
        """
        logging.info(
            f"Updating job status for job ID {job_id} to {'active' if is_active else 'inactive'}."
        )  # Log job status update
        loop = asyncio.get_event_loop()
        await loop.run_in_executor(
            None,
            lambda: self.client.table("job_listings")
            .update({"is_active": is_active})
            .eq("id", job_id)
            .execute(),
        )


class JobPageChecker:
    """
    Handles the logic of fetching job pages and verifying their status.
    """

    async def fetch_page_title(self, session: aiohttp.ClientSession, url: str) -> str:
        """
        Fetch the page title from the given URL asynchronously.
        Args:
            session: aiohttp session.
            url: The job URL.
        Returns:
            The page title as a string.
        """
        logging.info(
            f"Fetching page title from URL: {url}"
        )  # Log when fetching page title
        try:
            async with session.get(url, timeout=10) as response:
                if response.status == 200:
                    html = await response.text()
                    return self.extract_title(html)
        except (aiohttp.ClientError, asyncio.TimeoutError):
            return ""
        return ""

    @staticmethod
    def extract_title(html: str) -> str:
        """
        Extract the title from the HTML content.
        Args:
            html: HTML content of the page.
        Returns:
            Extracted page title.
        """
        from bs4 import BeautifulSoup

        soup = BeautifulSoup(html, "html.parser")
        title = soup.title.string if soup.title else ""
        return title.strip()

    async def is_job_active(
        self, session: aiohttp.ClientSession, title: str, url: str
    ) -> bool:
        """
        Check if the job is active based on its page title and source asynchronously.
        Args:
            session: aiohttp session.
            job: The job object.
        Returns:
            True if the job is active, False otherwise.
        """
        page_title = await self.fetch_page_title(session, url)
        if title in page_title:
            return True
        logging.info(f"{title=} not matching {page_title=} - Set Inactive")
        return False


class JobMaintenanceScript:
    """
    Main script to update job statuses asynchronously.
    """

    def __init__(
        self, db_client: SupabaseClient, checker: JobPageChecker, sources: List[str]
    ):
        self.db_client = db_client
        self.checker = checker
        self.sources = sources

    async def process_job(self, session: aiohttp.ClientSession, job):
        """
        Process a single job asynchronously.
        Args:
            session: aiohttp session.
            job: The job object.
        """
        logging.info(
            f"Processing job: {job['job_title']} {self.sources=} {job["source"]=}"
        )
        if job["source"] in self.sources:
            # make a reuest to the page
            # check if it returns 200 and
            # if the title of rec
            is_active = await self.checker.is_job_active(
                session, job["job_title"], job["application_link"]
            )
            if not is_active:
                print(f"Deactivating job {job['id']} - {job['job_title']}")
                await self.db_client.update_job_status(job["id"], False)
            else:
                print(f"Job {job['id']} - {job['job_title']} is still active.")

    async def run(self):
        """
        Executes the maintenance script asynchronously.
        """
        logging.info(
            "Running job maintenance script."
        )  # Log when the script starts running
        jobs = await self.db_client.fetch_jobs()
        async with aiohttp.ClientSession() as session:
            tasks = [self.process_job(session, job) for job in jobs]
            await asyncio.gather(*tasks)


if __name__ == "__main__":
    logging.info("Starting the job maintenance script.")  # Log when the script starts
    # Initialize Supabase client
    supabase_client = SupabaseClient(
        os.environ.get("SUPABASE_URL"), os.environ.get("SUPABASE_KEY")
    )

    # Initialize JobPageChecker with matching logic
    job_checker = JobPageChecker()

    # Initialize and run the maintenance script
    script = JobMaintenanceScript(
        supabase_client, job_checker, Config.SOURCES_TO_UPDATE
    )
    asyncio.run(script.run())
