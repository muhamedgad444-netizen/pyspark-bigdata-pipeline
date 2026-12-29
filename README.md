# Scalable NYC Taxi Analytics — PySpark & Kafka Pipeline

An end-to-end containerized Big Data pipeline that ingests, cleans, and analyzes **1.2 GB+ of NYC Yellow Taxi trip records** using **Apache Kafka**, **Apache Spark (PySpark)**, **Parquet**, and **Spark MLlib** for fare/duration prediction and spatial hotspot clustering.

## Architecture

```text
NYC TLC Trip CSVs (~1.3 GB)
       │  src/ingestion/download_tlc_data.py & kafka_producer.py
       ▼
Apache Kafka + Zookeeper (Streaming Ingestion)
       │  src/processing/spark_streaming.py & spark_cleaning.py
       ▼
Apache Spark Cluster (PySpark ETL -> Partitioned Parquet Storage)
       │  src/ml/taxi_ml_models.py & final_edition/02_Machine_Learning.ipynb
       ▼
Spark MLlib Models + Analytical Visualizations (visualizations/*.png)
```

## Project Structure

- `docker-compose.yml` — Containerized Zookeeper, Kafka, Spark Master/Worker, and PySpark Jupyter stack.
- `src/ingestion/` — TLC dataset downloader (`download_tlc_data.py`) and Kafka stream producer (`kafka_producer.py`).
- `src/processing/` — Batch PySpark cleaning (`spark_cleaning.py`) and Structured Streaming consumer (`spark_streaming.py`).
- `src/ml/taxi_ml_models.py` — Spark MLlib regression and clustering pipelines.
- `src/visualization/generate_charts.py` — Script generating summary analytics into `visualizations/`.
- `final_edition/` — End-to-end notebooks (`01_Data_Cleaning.ipynb`, `02_Machine_Learning.ipynb`, `03_Visualizations.ipynb`) and technical write-up (`Project_Paper_Big_Data.md`).
- `visualizations/` — Generated hourly demand, fare-by-day, distance distribution, top zones, rush-hour, and K-Means hotspot cluster charts.

## Tech Stack

- **Distributed Compute & Streaming:** Apache Spark (PySpark), Spark MLlib, Apache Kafka, Zookeeper
- **Storage & Format:** Apache Parquet, NYC TLC Trip Record CSVs
- **Infrastructure & Analysis:** Docker Compose, Python, JupyterLab, Matplotlib / Seaborn

## Setup & Usage

> **Note on Raw Data:** The ~1.3 GB NYC TLC CSV files are excluded from Git. Download them automatically via Step 1.

### 1. Download NYC TLC Trip Data (Jan–Apr 2023)

```bash
pip install -r requirements.txt
python src/ingestion/download_tlc_data.py
```

Or download manually from the [NYC TLC Trip Record Data portal](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) into `data/raw/` (`yellow_tripdata_2023-01.csv` through `2023-04.csv`).

### 2. Launch the Distributed Stack

```bash
docker-compose up -d
```

### 3. Open PySpark JupyterLab

Retrieve the access token from the container logs:

```bash
docker logs jupyter-spark
```

Open the printed JupyterLab URL and run the notebooks in `final_edition/` (`01_Data_Cleaning.ipynb` → `02_Machine_Learning.ipynb` → `03_Visualizations.ipynb`), or execute the modular scripts in `src/`.

### 4. Tear Down

```bash
docker-compose down
```