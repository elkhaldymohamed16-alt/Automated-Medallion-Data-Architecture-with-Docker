import json
from io import BytesIO
from minio import Minio
from bs4 import BeautifulSoup

# --- Configuration ---
MINIO_ENDPOINT = "minio:9000"
MINIO_ACCESS_KEY = "admin"
MINIO_SECRET_KEY = "password123"
BRONZE_BUCKET = "bronze"
SILVER_BUCKET = "silver"

# --- MinIO Setup ---
minio_client = Minio(
    MINIO_ENDPOINT,
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False
)

# Create the Silver Bucket if it doesn't exist
if not minio_client.bucket_exists(SILVER_BUCKET):
    minio_client.make_bucket(SILVER_BUCKET)
    print(f"✅ Bucket '{SILVER_BUCKET}' created in MinIO (Silver Layer).")

def clean_text(text):
    """Removes HTML tags and normalizes text."""
    if not text:
        return ""
    # Remove HTML using BeautifulSoup
    soup = BeautifulSoup(text, "html.parser")
    clean_string = soup.get_text(separator=" ")
    
    # Normalize by converting to lowercase and stripping extra whitespace
    return clean_string.strip().lower()

def process_bronze_to_silver():
    print(f"🔄 Processing data from '{BRONZE_BUCKET}' to '{SILVER_BUCKET}'...")
    
    # List all files currently in the bronze bucket
    objects = minio_client.list_objects(BRONZE_BUCKET)
    count = 0

    for obj in objects:
        # 1. Read the raw file from Bronze
        response = minio_client.get_object(BRONZE_BUCKET, obj.object_name)
        article_data = json.loads(response.read().decode('utf-8'))
        response.close()
        response.release_conn()

        # 2. Transformation (Cleaning)
        article_data['title'] = clean_text(article_data.get('title', ''))
        article_data['content'] = clean_text(article_data.get('content', ''))
        
        # 3. Convert back to JSON format
        clean_json = json.dumps(article_data)
        raw_data = BytesIO(clean_json.encode('utf-8'))
        length = raw_data.getbuffer().nbytes

        # 4. Save to Silver bucket
        minio_client.put_object(
            bucket_name=SILVER_BUCKET,
            object_name=obj.object_name, # We keep the exact same filename
            data=raw_data,
            length=length,
            content_type="application/json"
        )
        count += 1
        print(f"✨ Cleaned and moved to Silver: {obj.object_name}")

    print(f"🎉 Successfully processed {count} articles into the Silver Layer!")

if __name__ == "__main__":
    process_bronze_to_silver()