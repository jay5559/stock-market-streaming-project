# 🚀 Real-Time Stock Market Streaming Analytics Pipeline on GCP

A production-style real-time streaming analytics pipeline built using Google Cloud Platform (GCP), Apache Beam, Dataflow, Pub/Sub, BigQuery, and Looker Studio.

This project continuously fetches stock market data from the Alpha Vantage API, streams it through Pub/Sub, processes it in real time using Apache Beam running on Dataflow, stores analytical data in BigQuery, and visualizes live market insights in Looker Studio dashboards.

---

# 📌 Project Overview

This project demonstrates:

- Real-time streaming data engineering
- Streaming ETL pipelines
- Apache Beam transformations
- Windowed aggregations
- Invalid data filtering
- BigQuery optimization
- Materialized Views
- Cloud-native architecture on GCP

The system processes stock market events continuously and generates live analytics such as:
- Average stock prices
- Trading volumes
- Top traded stocks
- Market trends

---

# 🏗️ Architecture

```text
                    ┌─────────────────────┐
                    │   Alpha Vantage API │
                    └──────────┬──────────┘
                               │
                               ▼
                    ┌─────────────────────┐
                    │ Python Producer App │
                    └──────────┬──────────┘
                               │
                               ▼
                    ┌─────────────────────┐
                    │   Google Pub/Sub    │
                    └──────────┬──────────┘
                               │
                               ▼
                    ┌─────────────────────┐
                    │ Apache Beam Pipeline│
                    │    (Dataflow)       │
                    └──────────┬──────────┘
                               │
          ┌────────────────────┴────────────────────┐
          ▼                                         ▼
┌─────────────────────┐                 ┌─────────────────────┐
│ BigQuery Raw Table  │                 │ BigQuery Analytics  │
└─────────────────────┘                 └─────────────────────┘
                               │
                               ▼
                    ┌─────────────────────┐
                    │ Materialized Views  │
                    └──────────┬──────────┘
                               ▼
                    ┌─────────────────────┐
                    │ Looker Studio       │
                    │ Dashboard           │
                    └─────────────────────┘
```

---

# ⚙️ Tech Stack

| Service | Technology |
|---|---|
| Cloud Platform | Google Cloud Platform |
| Messaging Queue | Pub/Sub |
| Stream Processing | Apache Beam |
| Managed Streaming | Dataflow |
| Data Warehouse | BigQuery |
| Dashboard | Looker Studio |
| Programming Language | Python |
| Data Source | Alpha Vantage API |

---

# ✨ Features

- Real-time stock market streaming
- Pub/Sub event ingestion
- Apache Beam streaming pipeline
- Dataflow managed processing
- Fixed window aggregations
- Invalid data filtering
- BigQuery partitioning
- BigQuery clustering
- Materialized views
- Real-time dashboards
- Scalable cloud-native architecture

---

# 📂 Project Structure

```text
gcp-real-time-stock-market-analytics/
│
├── producer/
│   └── stock_producer.py
│
├── dataflow/
│   └── streaming_pipeline.py
│
├── bigquery/
│   ├── raw_table.sql
│   ├── analytics_table.sql
│   └── materialized_view.sql
│
├── dashboard/
├── architecture/
├── screenshots/
├── requirements.txt
└── README.md
```

---

# 📊 Streaming Concepts Used

| Concept | Description |
|---|---|
| Streaming ETL | Real-time ingestion and transformation |
| Windowing | 1-minute fixed windows |
| Event-Time Processing | Event timestamp processing |
| Filtering | Invalid records removal |
| Aggregation | Average price and volume calculations |
| Materialized Views | Optimized analytical queries |

---

# 📈 Data Source

Stock market data is fetched from:

https://www.alphavantage.co/

Tracked Stocks:
- AAPL
- MSFT
- TSLA
- NVDA
- AMZN

---

# 🗄️ BigQuery Tables

## 1. Raw Streaming Table

### Table Name

```sql
stock_market_ds.stock_raw_data
```

### Schema

```sql
CREATE TABLE stock_market_ds.stock_raw_data (
    symbol STRING,
    price FLOAT64,
    volume INT64,
    event_time TIMESTAMP,
    source STRING
)
PARTITION BY DATE(event_time)
CLUSTER BY symbol;
```

---

## 2. Analytics Table

### Table Name

```sql
stock_market_ds.stock_analytics
```

### Schema

```sql
CREATE TABLE stock_market_ds.stock_analytics (
    symbol STRING,
    avg_price FLOAT64,
    total_volume INT64,
    window_start TIMESTAMP,
    window_end TIMESTAMP
)
PARTITION BY DATE(window_start)
CLUSTER BY symbol;
```

---

# ⚡ Materialized View

```sql
CREATE MATERIALIZED VIEW stock_market_ds.mv_stock_summary AS
SELECT
    symbol,
    AVG(price) AS avg_price,
    SUM(volume) AS total_volume,
    COUNT(*) AS total_records
FROM stock_market_ds.stock_raw_data
GROUP BY symbol;
```

---

# 🚀 Setup Instructions

## 1. Clone Repository

```bash
git clone https://github.com/yourusername/gcp-real-time-stock-market-analytics.git
```

## 2. Create Virtual Environment

```bash
python -m venv venv
```

### Activate Environment

#### Windows

```bash
venv\Scripts\activate
```

#### Mac/Linux

```bash
source venv/bin/activate
```

---

## 3. Install Dependencies

```bash
pip install -r requirements.txt
```

---

## 4. Authenticate GCP

```bash
gcloud auth application-default login
```

---

## 5. Set GCP Project

```bash
gcloud config set project YOUR_PROJECT_ID
```

---

## 6. Create Pub/Sub Topic

```bash
gcloud pubsub topics create stock-market-topic
```

---

## 7. Create Pub/Sub Subscription

```bash
gcloud pubsub subscriptions create stock-market-sub \
--topic=stock-market-topic
```

---

## 8. Create BigQuery Dataset

```bash
bq mk stock_market_ds
```

---

## 9. Create Cloud Storage Bucket

```bash
gsutil mb gs://your-stock-market-bucket
```

---

# ▶️ Run Stock Producer

Navigate to producer directory:

```bash
cd producer
```

Run producer:

```bash
python stock_producer.py
```

Expected Output:

```text
Published: {'symbol': 'AAPL', 'price': 213.44}
Published: {'symbol': 'TSLA', 'price': 341.12}
```

---

# ▶️ Run Streaming Pipeline

Navigate to dataflow directory:

```bash
cd dataflow
```

## Local Execution

```bash
python streaming_pipeline.py
```

## Run on Dataflow

```bash
python streaming_pipeline.py \
  --runner DataflowRunner \
  --project YOUR_PROJECT_ID \
  --region us-central1 \
  --temp_location gs://YOUR_BUCKET/temp \
  --staging_location gs://YOUR_BUCKET/staging \
  --streaming
```

---

# 📊 Dashboard Metrics

The Looker Studio dashboard displays:

- Live stock prices
- Average stock price
- Total traded volume
- Top gainers
- Top traded stocks
- Real-time market trends

---

# 🧠 Skills Demonstrated

- Google Cloud Platform
- Pub/Sub
- Apache Beam
- Dataflow
- BigQuery
- Streaming ETL
- Real-Time Analytics
- Windowing
- BigQuery Optimization
- Materialized Views
- Cloud Architecture
- Python Development

---

# 🔮 Future Improvements

- Sliding windows
- Watermarks
- Late data handling
- Dead-letter queue
- Real-time alerts
- BigQuery ML forecasting
- Vertex AI integration
- Kafka integration
- Docker deployment
- Kubernetes deployment

---

# 📦 Sample Streaming Event

```json
{
  "symbol": "AAPL",
  "price": 213.44,
  "volume": 2345000,
  "event_time": "2026-05-25T12:30:00",
  "source": "alpha_vantage"
}
```

---

# 📸 Screenshots

Add screenshots here:
- Dataflow pipeline
- BigQuery tables
- Looker dashboard
- Pub/Sub metrics

---

# 👨‍💻 Author

Jay Soni
(GCP Professional Data Engineer)
