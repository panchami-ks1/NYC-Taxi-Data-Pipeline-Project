# 🚕 NYC Taxi Data Pipeline Project

This project demonstrates a modern **data pipeline** using **Apache Spark**, **Airflow**, and **PostgreSQL** to ingest, process, and analyze NYC Taxi trip data.

---

## 📌 Project Structure
```bash
nyc_taxi_project/
├── data/                          # Sample dataset (CSV/Parquet)
│   └── yellow_tripdata_sample.csv
├── dags/                          # Airflow DAGs
│   └── nyc_taxi_etl_dag.py
├── spark_etl.py                   # Spark ETL job
├── docker-compose.yml             # Docker setup for Airflow, Spark, and Postgres
├── requirements.txt               # Python dependencies
└── README.md                      
```
## 🎯 Project Goal

The goal is to:

- Ingest raw NYC yellow taxi trip data (CSV/Parquet).
- Clean and transform it using **Apache Spark**.
- Filter and enrich the data (e.g., compute trip durations).
- Store the processed data into a **PostgreSQL** database.
- Orchestrate everything using **Apache Airflow**.

---

## ⚙️ Tech Stack

| Tool         | Purpose                        |
|--------------|--------------------------------|
| Apache Spark | Data transformation and ETL    |
| Apache Airflow | Workflow orchestration       |
| PostgreSQL   | Data storage (warehouse)       |
| Docker       | Containerized deployment       |
| Python       | Primary language               |

---

## 🚀 Getting Started

### 1️⃣ Clone the Repository

```bash
git clone https://github.com/your-username/nyc_taxi_project.git
cd nyc_taxi_project

```

### 2️⃣ Build and start the environment
```bash
docker-compose up --build
```
This will start:
	•	PostgreSQL database
	•	Airflow Webserver & Scheduler
	•	Spark Master & Worker
### 3️⃣ Initialize Airflow Database
```bash
docker-compose run --rm webserver airflow db init
````
### 4️⃣ Create Airflow Admin User
```bash
docker-compose run --rm webserver airflow users create \
  --username admin \
  --firstname Admin \
  --lastname User \
  --role Admin \
  --email admin@example.com \
  --password admin
  ````
### 5️⃣ Access the Airflow UI
Go to: http://localhost:8080

Login with:
```bash
Username: admin
Password: admin
````
Trigger the DAG named nyc_taxi_etl.
### 📌 References
	•	NYC TLC Open Data
	•	Apache Spark Docs
	•	Apache Airflow Docs
	•	Docker Compose Docs
