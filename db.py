from supabase import create_client, Client
import os


# Connect to Supabase
def connect_to_supabase():
    # Replace with your Supabase project details
    url = os.environ.get("SUPABASE_URL")
    key = os.environ.get("SUPABASE_KEY")
    return create_client(url, key)


# Insert data into Supabase
def insert_into_supabase(data):
    supabase: Client = connect_to_supabase()
    try:
        response = supabase.table("scraped_data").insert(data).execute()
        if response.get("status_code") == 201:
            print("Row inserted successfully!")
        else:
            print(f"Failed to insert row: {response}")
    except Exception as e:
        print(f"Error inserting into Supabase: {e}")
        raise Exception("Database insertion failed") from e
