import requests
from bs4 import BeautifulSoup
import json
import time
from confluent_kafka import Producer

# --- Configuration ---
RSS_FEED_URL = "https://www.aljazeera.com/xml/rss/all.xml"
KAFKA_TOPIC = "news_stream"
KAFKA_BROKER = "kafka:9092"

# --- Kafka Producer Setup ---
conf = {'bootstrap.servers': KAFKA_BROKER}
producer = Producer(conf)

def delivery_report(err, msg):
    """Callback triggered by Kafka to check if message was delivered."""
    if err is not None:
        print(f"❌ Message delivery failed: {err}")
    else:
        print(f"✅ Article sent to Kafka topic '{msg.topic()}'")

def fetch_news():
    """Scrapes the RSS feed and extracts article data."""
    print(f"Fetching news from {RSS_FEED_URL}...")
    response = requests.get(RSS_FEED_URL)
    
    if response.status_code != 200:
        print("Failed to retrieve the feed.")
        return []

    soup = BeautifulSoup(response.content, 'xml')
    articles = soup.find_all('item')
    news_list = []

    for item in articles:
        article = {
            "title": item.title.text if item.title else "No Title",
            "link": item.link.text if item.link else "No Link",
            "published_date": item.pubDate.text if item.pubDate else "No Date",
            "source": "Al Jazeera",
            "category": "General", # We can enhance this later
            "content": item.description.text if item.description else "No Content"
        }
        news_list.append(article)
        
    return news_list

def stream_to_kafka():
    """Pushes the scraped articles to Kafka in real-time."""
    articles = fetch_news()
    
    print(f"Found {len(articles)} articles. Streaming to Kafka...")
    
    for article in articles:
        # Convert the Python dictionary to a JSON string
        json_data = json.dumps(article)
        
        # Send to Kafka
        producer.produce(KAFKA_TOPIC, json_data.encode('utf-8'), callback=delivery_report)
        producer.poll(0) # Trigger the delivery report callback
        
        # Small delay to simulate real-time streaming
        time.sleep(0.5) 
        
    # Wait for any outstanding messages to be delivered
    producer.flush()
    print("🎉 All articles successfully streamed!")

if __name__ == "__main__":
    stream_to_kafka()