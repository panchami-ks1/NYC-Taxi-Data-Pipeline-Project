# NYC Taxi Data Pipeline Project

A containerized batch ETL pipeline built with **PySpark**, **Apache Airflow**, **PostgreSQL**, and **Docker Compose** to ingest NYC TLC Yellow Taxi trip records (Parquet), clean and enrich trip metrics, and load analytical records into PostgreSQL.

---

## Overview

- **Extract:** Reads NYC TLC Yellow Taxi trip data in columnar Parquet format (`data/yellow_tripdata_2023-01.parquet`).
- **Transform (`spark_etl.py`):**
  - Casts `tpep_pickup_datetime` and `tpep_dropoff_datetime` to Spark timestamps (`pickup_datetime`, `dropoff_datetime`).
  - Filters out invalid trips (`passenger_count > 0`, `trip_distance > 0`, `total_amount > 0`).
  - Derives `trip_duration` in minutes (`round((dropoff - pickup) / 60, 2)`).
  - Projects 7 analytical columns: `pickup_datetime`, `dropoff_datetime`, `passenger_count`, `trip_distance`, `total_amount`, `tip_amount`, `trip_duration`.
- **Load:** Writes the transformed dataset to the `nyc_taxi` table in PostgreSQL (`if_exists="replace"`).
- **Orchestrate (`dags/nyc_taxi_etl_dag.py`):** Defines the `nyc_taxi_etl_dag` Airflow DAG running on a `@daily` schedule with `catchup=False` and 1 retry after a 5-minute delay.

---

## Architecture

```mermaid
flowchart LR
    Parquet["NYC TLC Parquet (data/yellow_tripdata_2023-01.parquet)"] --> Spark["PySpark ETL (spark_etl.py)"]
    Airflow["Apache Airflow (nyc_taxi_etl_dag @daily)"] -->|"Triggers BashOperator"| Spark
    Spark -->|"Clean, filter, compute trip_duration"| PG[("PostgreSQL (nyc_taxi table)")]
```

### Docker Compose Services (`docker-compose.yml`)
- `postgres` (`postgres:13`) — Airflow metadata database.
- `webserver` (`apache/airflow:2.9.1-python3.10`, port `8080`) — Airflow UI (`LocalExecutor`).
- `scheduler` (`apache/airflow:2.9.1-python3.10`) — Airflow DAG scheduler.
- `spark-master` (`bitnami/spark:3.5`, ports `7077`, `8081`) & `spark-worker` — Standalone Spark cluster services.

---

## Tech Stack

| Layer | Technology |
| :--- | :--- |
| **Processing** | Python `3.10`, PySpark (`bitnami/spark:3.5`), Pandas |
| **Orchestration** | Apache Airflow `2.9.1` (`LocalExecutor`) |
| **Storage** | PostgreSQL `13`, SQLAlchemy, `psycopg2-binary`, Parquet |
| **Containerization** | Docker Compose |

---

## Project Structure

```text
NYC-Taxi-Data-Pipeline-Project/
├── dags/
│   └── nyc_taxi_etl_dag.py                  # Airflow DAG (dag_id: nyc_taxi_etl_dag)
├── data/
│   └── yellow_tripdata_2023-01.parquet      # NYC TLC Jan 2023 Yellow Taxi dataset
├── spark_etl.py                             # PySpark extract/transform/load script
├── docker-compose.yml                       # Airflow, PostgreSQL, and Spark services
├── requirements.txt                         # Python dependencies
└── README.md
```

---

## Getting Started

### Prerequisites
- Docker & Docker Compose
- *(For standalone local ETL run)* Python 3.10+, Java/JDK (for PySpark), and a PostgreSQL instance

### 1. Start Airflow & Spark Services

```bash
git clone https://github.com/panchami-ks1/NYC-Taxi-Data-Pipeline-Project.git
cd NYC-Taxi-Data-Pipeline-Project

docker-compose up -d
```

### 2. Initialize Airflow Metadata DB & Create Admin User

```bash
docker-compose run --rm webserver airflow db init

docker-compose run --rm webserver airflow users create \
  --username admin \
  --firstname Admin \
  --lastname User \
  --role Admin \
  --email admin@example.com \
  --password admin
```

- **Airflow UI:** `http://localhost:8080` (DAG ID: `nyc_taxi_etl_dag`)
- **Spark Master UI:** `http://localhost:8081`

### 3. Run ETL Script Locally (Standalone)

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
python spark_etl.py
```

> **Current Environment Caveats:**
> - `spark_etl.py` currently targets `postgresql+psycopg2://airflow:airflow@localhost/nyc_taxi` (requires a local PostgreSQL server with database `nyc_taxi` and user `airflow`/`airflow`).
> - Inside Docker Compose, the stock `apache/airflow:2.9.1-python3.10` image does not pre-install `spark-submit` or `requirements.txt`, and `docker-compose.yml` only creates the `airflow` database without exposing port `5432` to `localhost`. See the hardening roadmap below to run the DAG end-to-end inside Docker.

---

## Production Hardening Roadmap

- **Distributed JDBC Load:** Replace `df_selected.toPandas().to_sql(...)` with Spark's native `df_selected.write.jdbc(...)` to avoid driver OOM on multi-million-row datasets.
- **Wire Airflow to the Spark Cluster:** Add a custom `Dockerfile` (or `SparkSubmitOperator`) targeting `spark://spark-master:7077`, mount project/data volumes on Spark nodes, and configure `DATABASE_URL` via environment variables pointing to the `postgres` service.
- **Externalize Raw Data:** Remove the 45.5 MB `data/yellow_tripdata_2023-01.parquet` file from Git and replace it with a parameterized download task or object storage (S3/GCS) + a small sample fixture.
- **Incremental & Partitioned Loads:** Partition loads by pickup date instead of full-table replacement (`if_exists="replace"`).
- **Repo Hygiene:** Remove duplicate `dags/README.md` and committed `dags/__pycache__/`, expand `.gitignore`, and pin versions in `requirements.txt`.

---

## References

- [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [Apache Spark Documentation](https://spark.apache.org/docs/latest/)
