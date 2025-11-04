# Music Trend Pipeline — Real-Time Streaming (Pro Edition)

This is a **mostly complete, real-working** data engineering project that tracks trending songs & artists from Spotify, YouTube, and Twitter/X.

### Features
- Kafka producers for **mock** and **real API** ingestion (toggle via env)
- Spark Structured Streaming aggregates with **1‑minute windows**
- **Trending Score** computation + enrichment
- **Redis** sink for live Top‑N
- **Postgres warehouse** + dbt-ready models
- **FastAPI** service for `/top-trends` (Redis or Postgres)
- **Streamlit** dashboard
- **Airflow DAG** for hourly batch aggregation and DQ checks
- **Data Quality** lightweight checks (nulls, schema)

---

## Quick Start (Local, Mock Mode — no API keys)
1. Install dependencies (recommended in a venv):  
   ```bash
   pip install -r requirements.txt
   ```
2. Start infra (Kafka, Zookeeper, Redis, Postgres):  
   ```bash
   docker compose up -d
   ```
3. Run mock producers in 3 terminals (or use the script):  
   ```bash
   python scripts/run_local_demo.py
   ```
4. Start Spark Streaming Job:  
   ```bash
   python etl/spark_streaming/streaming_job.py
   ```
5. Generate daily aggregates + load Postgres:  
   ```bash
   python etl/batch/daily_aggregates.py
   python warehouse/load_postgres.py
   ```
6. Start API & Dashboard:  
   ```bash
   uvicorn services.api.app:app --reload
   streamlit run analytics/streamlit_app/app.py
   ```

Open Streamlit at http://localhost:8501 and API docs at http://127.0.0.1:8000/docs

---

## Switch to Real API Ingestion
- Fill `.env` with API creds (Spotify Client ID/Secret, YouTube API key, Twitter Bearer).
- Set `USE_REAL_APIS=true` and run the ingestion scripts from `ingestion/*/real_*.py` OR set `REAL_MODE=true` in mock scripts to auto-switch.

**Note:** Real APIs have rate limits; producers implement basic backoff & checkpoint cursors.

---

## Services
- Kafka: `localhost:9092`, topics: `spotify_events`, `youtube_events`, `tweet_events`
- Redis: `localhost:6379` (sorted sets: `top:songs:1m`, `top:artists:1m`)
- Postgres: `localhost:5432` (db: `musicdb`, user `music`, pass `music`)

---

## Project Layout
See folders for `ingestion/`, `etl/`, `analytics/`, `services/`, `airflow/`, `warehouse/`, `config/`, `kafka/`, `infra/`, `scripts/`, `dbt/`.
