from supabase import create_client, Client
import os
from dotenv import load_dotenv

load_dotenv()


# Connect to Supabase
def connect_to_supabase():
    url = os.environ.get("SUPABASE_URL")
    key = os.environ.get("SUPABASE_KEY")
    return create_client(url, key)


# Insert data into Supabase
def insert_into_supabase(data, client):
    try:
        print(f"Inserting {data["link"]=}")
        client.table("scraped_data").insert(data).execute()
    except Exception as e:
        print(f"Could not write {data=}")
        print(f"{data.get("link")} insertion failed: {e}")
        raise Exception("Database insertion failed") from e


def get_jobs_urls(client):
    try:
        response = client.table("scraped_data").select("link").execute()
        links = [item["link"] for item in response.data]
        return links
    except Exception as e:
        print(f"URL read failed: {e}")
        raise Exception("Database read failed") from e
