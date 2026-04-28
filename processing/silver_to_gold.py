import json
import psycopg2
from minio import Minio

# --- Configuration ---
MINIO_ENDPOINT = "minio:9000"
MINIO_ACCESS_KEY = "admin"
MINIO_SECRET_KEY = "password123"
SILVER_BUCKET = "silver"

# PostgreSQL Configuration
DB_CONFIG = {
    'dbname': 'news_dw',
    'user': 'postgres',
    'password': 'admin123', # We added the password here!
    'host': 'postgres_dw',
    'port': '5432'
}

# --- MinIO Setup ---
minio_client = Minio(
    MINIO_ENDPOINT,
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False
)

def load_silver_to_gold():
    print("🔄 Connecting to PostgreSQL Data Warehouse...")
    
    try:
        # Connect to PostgreSQL
        conn = psycopg2.connect(**DB_CONFIG)
        cursor = conn.cursor()
        
        print(f"📥 Reading cleaned data from '{SILVER_BUCKET}'...")
        
        # List all cleaned files in the Silver bucket
        objects = minio_client.list_objects(SILVER_BUCKET)
        inserted_count = 0

        for obj in objects:
            # 1. Read the clean file from Silver
            response = minio_client.get_object(SILVER_BUCKET, obj.object_name)
            article_data = json.loads(response.read().decode('utf-8'))
            response.close()
            response.release_conn()

            # 2. SQL Insert Query
            insert_query = """
                INSERT INTO articles_gold (title, link, published_date, source, category, content)
                VALUES (%s, %s, %s, %s, %s, %s)
            """
            
            # 3. Execute Insert
            cursor.execute(insert_query, (
                article_data.get('title'),
                article_data.get('link'),
                article_data.get('published_date'),
                article_data.get('source'),
                article_data.get('category'),
                article_data.get('content')
            ))
            inserted_count += 1
            print(f"📊 Inserted into Gold DB: {article_data.get('title')[:30]}...")

        # 4. Commit transactions and close
        conn.commit()
        cursor.close()
        conn.close()
        
        print(f"🎉 Successfully loaded {inserted_count} articles into the Data Warehouse!")

    except Exception as e:
        print(f"❌ Error loading data: {e}")

if __name__ == "__main__":
    load_silver_to_gold()