import json
import time
from io import BytesIO
from minio import Minio
from confluent_kafka import Consumer

# --- Configuration ---
KAFKA_BROKER = "kafka:9092"
KAFKA_TOPIC = "news_stream"
MINIO_ENDPOINT = "minio:9000"
MINIO_ACCESS_KEY = "admin"
MINIO_SECRET_KEY = "password123"
BRONZE_BUCKET = "bronze"

# --- MinIO Setup ---
minio_client = Minio(
    MINIO_ENDPOINT,
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False # Localhost, no HTTPS required
)

# Create the Bucket (Main folder) if it doesn't exist
if not minio_client.bucket_exists(BRONZE_BUCKET):
    minio_client.make_bucket(BRONZE_BUCKET)
    print(f"✅ Bucket '{BRONZE_BUCKET}' created in MinIO (Bronze Layer).")

# --- Kafka Consumer Setup ---
consumer = Consumer({
    'bootstrap.servers': KAFKA_BROKER,
    'group.id': 'bronze_ingestion_group',
    'auto.offset.reset': 'earliest'
})

consumer.subscribe([KAFKA_TOPIC])

def consume_and_store():
    print(f"🎧 Listening to Kafka for data to move to '{BRONZE_BUCKET}'...")
    
    try:
        while True:
            # Poll asks Kafka for data. If nothing arrives for 5 seconds, it returns None.
            msg = consumer.poll(timeout=5.0)
            
            if msg is None:
                print("⏱️  No new messages for 5 seconds. Closing consumer.")
                break  # Exits the loop cleanly so Airflow knows the task is done
                
            if msg.error():
                print(f"❌ Consumer error: {msg.error()}")
                continue
            
            # Decode the message
            article_data = msg.value().decode('utf-8')
            article_json = json.loads(article_data)
            
            # Create a unique filename using a system timestamp
            file_name = f"article_{int(time.time() * 1000)}.json"
            
            # Convert text to bytes for MinIO storage
            raw_data = BytesIO(article_data.encode('utf-8'))
            length = raw_data.getbuffer().nbytes
            
            # Upload file to MinIO
            minio_client.put_object(
                bucket_name=BRONZE_BUCKET,
                object_name=file_name,
                data=raw_data,
                length=length,
                content_type="application/json"
            )
            print(f"💾 Saved '{article_json['title'][:30]}...' to Bronze Layer as {file_name}")
            
    except KeyboardInterrupt:
        print("\n🛑 Consumer stopped.")
    finally:
        consumer.close()

if __name__ == "__main__":
    consume_and_store()