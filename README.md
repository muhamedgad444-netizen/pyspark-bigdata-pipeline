# Scalable NYC Taxi Analytics
### An End-to-End Big Data Pipeline using Spark, Kafka, and MLlib

Welcome to the final submission for the Introduction to Big Data project (Spring 2026).

This project implements a complete, containerized Big Data pipeline to ingest, clean, and analyze over 1.2 GB of NYC Yellow Taxi trip data. It features a distributed architecture using Apache Kafka, Apache Spark, and Parquet storage to handle scale, alongside Spark MLlib for predictive modeling.

## 📁 Project Structure

*   `final_edition/Project_Paper_Big_Data.md` - **The Final Project Paper** (IEEE Format, covering all rubric requirements).
*   `notebooks/Big_Data_Project.ipynb` - **Interactive Jupyter Notebook** containing the entire Spark cleaning, training, and clustering pipeline.
*   `docker-compose.yml` - The infrastructure configuration to launch Zookeeper, Kafka, Spark Master/Worker, and the PySpark Jupyter Server.
*   `src/` - The Python source code modules for Kafka ingestion, PySpark cleaning, machine learning models, and visualizations.
*   `visualizations/` - Analytical charts generated from the pipeline.
*   `data/` - Storage directory for the raw CSVs, cleaned Parquet files, and model outputs.

## 🚀 How to Run the Project

This project uses Docker to ensure a reproducible, conflict-free environment.

> **⚠️ Note on Raw Data:** The raw NYC TLC CSV files (~1.3 GB total) are **not included** in this submission zip to keep the file size manageable. They are freely available from the official TLC website and can be downloaded automatically using the script below (Step 0).

### Step 0: Download the Raw Data (One-Time Setup)

Before running the pipeline, download the NYC Yellow Taxi trip data by running:

```bash
python src/ingestion/download_tlc_data.py
```

This will automatically download the 4 monthly CSV files (Jan–Apr 2023) into `data/raw/`. An internet connection is required. The download may take a few minutes depending on your connection speed.

Alternatively, you can manually download the files from the [NYC TLC Trip Record Data page](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) and place them in the `data/raw/` directory:
- `yellow_tripdata_2023-01.csv`
- `yellow_tripdata_2023-02.csv`
- `yellow_tripdata_2023-03.csv`
- `yellow_tripdata_2023-04.csv`

---

### Step 1: Start the Infrastructure

Open a terminal in this directory and run:
```bash
docker-compose up -d
```

### Step 2: Access the Interactive Environment

Check the Jupyter server logs to get your secure access token:
```bash
docker logs jupyter-spark
```

### Step 3: Run the Code

Copy the URL (e.g., `http://127.0.0.1:8888/lab?token=...`) into your browser. Navigate to the `notebooks/` folder and open `Big_Data_Project.ipynb`. From there, you can execute the cells interactively!

### Step 4: Shutdown

When finished grading, safely shut down the cluster:
```bash
docker-compose down
```

---
*Developed for CSCI461: Introduction to Big Data.*
