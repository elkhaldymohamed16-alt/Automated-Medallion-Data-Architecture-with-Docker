# Automated Medallion Data Architecture with Docker

A production-ready data pipeline implementing the **Medallion Architecture** (Bronze → Silver → Gold layers) with real-time data streaming, automated orchestration, and analytics dashboarding.

## 🏗️ Architecture Overview

This project automates a complete data engineering workflow:

```
News RSS Feed → Kafka (Streaming) → MinIO (Bronze)
                                        ↓
                                  Data Cleaning (Silver)
                                        ↓
                                  PostgreSQL DW (Gold)
                                        ↓
                                  Streamlit Dashboard
```

**Pipeline Orchestration:** Apache Airflow (runs every 15 minutes)

## 🛠️ Tech Stack

| Component | Purpose |
|-----------|---------|
| **Apache Airflow** | Workflow orchestration & scheduling |
| **Apache Kafka** | Real-time event streaming |
| **MinIO** | Object storage (Bronze & Silver layers) |
| **PostgreSQL** | Data warehouse (Gold layer) |
| **Streamlit** | Interactive analytics dashboard |
| **Docker & Docker Compose** | Container orchestration |
| **Python 3.12** | Data processing scripts |

## 📦 Project Structure

```
.
├── dags/
│   └── news_pipeline.py              # Airflow DAG definition
├── scraper/
│   └── news_scraper.py               # RSS feed scraper → Kafka producer
├── processing/
│   ├── kafka_to_bronze.py            # Kafka consumer → MinIO (Bronze)
│   ├── bronze_to_silver.py           # Data cleaning (Silver layer)
│   └── silver_to_gold.py             # Load to PostgreSQL (Gold layer)
├── dashboards/
│   └── app.py                        # Streamlit analytics dashboard
├── docker-compose.yml                # Container orchestration
├── Dockerfile                        # Airflow container image
├── requirements.txt                  # Python dependencies
└── airflow.cfg                       # Airflow configuration
```

## 🚀 Quick Start

### Prerequisites
- Docker & Docker Compose installed
- Git
- ~4GB free disk space

### Installation & Running

1. **Clone the repository:**
   ```bash
   git clone https://github.com/elkhaldymohamed16-alt/Automated-Medallion-Data-Architecture-with-Docker.git
   cd Automated-Medallion-Data-Architecture-with-Docker
   ```

2. **Build and start all services:**
   ```bash
   sudo docker compose up --build -d
   ```

3. **Verify all containers are running:**
   ```bash
   sudo docker compose ps
   ```

### Access the Components

| Service | URL | Credentials |
|---------|-----|-------------|
| **Airflow UI** | http://localhost:8080 | admin / V9bGtbdXHXsbna9f |
| **MinIO Console** | http://localhost:9001 | admin / password123 |
| **Streamlit Dashboard** | http://localhost:8501 | (No auth) |
| **PostgreSQL** | localhost:5432 | postgres / admin123 |

## 📊 Pipeline Workflow

### Step 1: News Scraping (`scrape_news`)
- Fetches articles from **Al Jazeera RSS feed**
- Extracts: title, link, published_date, source, category, content
- Produces to Kafka topic: `news_stream`
- **Status:** ✅ Runs to completion, produces 50+ articles

### Step 2: Kafka to Bronze (`kafka_to_bronze`)
- Consumes messages from Kafka
- **Fixed timeout:** Exits after 5 seconds of no messages (prevents Airflow hang)
- Stores raw JSON files in MinIO Bronze bucket
- **Status:** ✅ Professional confluent_kafka implementation

### Step 3: Data Cleaning (`bronze_to_silver`)
- Reads raw files from Bronze bucket
- Cleans HTML tags and normalizes text
- Converts to lowercase, removes extra whitespace
- Stores cleaned data in MinIO Silver bucket

### Step 4: Data Warehouse Load (`silver_to_gold`)
- Reads cleaned data from Silver bucket
- Inserts into PostgreSQL `articles_gold` table
- Maintains data integrity with 6 columns

### Step 5: Analytics Dashboard
- Streamlit app queries PostgreSQL Gold layer
- Displays key metrics: total articles, unique sources, latest ingestion
- Interactive visualizations with Plotly

## 🔧 Configuration

### Kafka Settings
```python
KAFKA_BROKER = "kafka:9092"
KAFKA_TOPIC = "news_stream"
consumer_timeout_ms = 5000  # 5-second graceful exit
```

### MinIO Buckets
- **bronze** - Raw article data
- **silver** - Cleaned article data

### PostgreSQL Tables
```sql
CREATE TABLE articles_gold (
    id SERIAL PRIMARY KEY,
    title TEXT,
    link TEXT,
    published_date TEXT,
    source TEXT,
    category TEXT,
    content TEXT,
    ingestion_timestamp TIMESTAMP DEFAULT NOW()
)
```

## 📈 Airflow Scheduling

- **DAG ID:** `news_medallion_pipeline`
- **Schedule:** Every 15 minutes
- **Retries:** 1 attempt if failed
- **Retry Delay:** 5 minutes

## 🐛 Troubleshooting

### Issue: Kafka consumer hangs indefinitely
**Fix:** The `consumer_timeout_ms=5000` parameter in `kafka_to_bronze.py` ensures graceful exit after 5 seconds of inactivity.

### Issue: "No module named 'kafka'"
**Fix:** Ensure `confluent-kafka` is in `requirements.txt`. Docker will install all dependencies during build.

### Issue: MinIO connection refused
**Fix:** Verify MinIO container is running: `sudo docker compose ps`

### View Logs
```bash
sudo docker compose logs -f airflow-scheduler
sudo docker compose logs -f kafka
sudo docker compose logs -f postgres
```

## 📝 Key Features

✅ **Fully Automated:** Airflow orchestrates the entire pipeline  
✅ **Production-Grade:** Enterprise Kafka library (confluent_kafka)  
✅ **Graceful Timeouts:** No hanging tasks  
✅ **Scalable Storage:** MinIO object storage for Bronze/Silver layers  
✅ **Data Warehouse:** PostgreSQL for analytical queries  
✅ **Interactive Dashboards:** Streamlit for real-time analytics  
✅ **Containerized:** Everything runs in Docker

## 🧪 Testing

To manually test the pipeline:

```bash
# Test scraper only
sudo docker compose exec airflow python3 /app/scraper/news_scraper.py

# Test Kafka consumer
sudo docker compose exec airflow python3 /app/processing/kafka_to_bronze.py

# Check MinIO contents
# Visit http://localhost:9001 and browse buckets
```

## 📚 Learning Resources

- [Apache Airflow Docs](https://airflow.apache.org/)
- [Apache Kafka Docs](https://kafka.apache.org/)
- [MinIO Docs](https://docs.min.io/)
- [Medallion Architecture](https://www.databricks.com/blog/2022/06/24/lifecycle-of-a-delta-table-lakehouse-data-engineering.html)

## 👤 Author

**Amine El Khaldy**  
GitHub: [@elkhaldymohamed16-alt](https://github.com/elkhaldymohamed16-alt)

## 📄 License

This project is open source and available under the MIT License.

---

**Last Updated:** April 28, 2026  
**Status:** ✅ Production Ready
