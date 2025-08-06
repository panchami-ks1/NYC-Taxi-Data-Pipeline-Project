from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, round
import pandas as pd
from sqlalchemy import create_engine

# Create Spark session
spark = SparkSession.builder \
    .appName("NYC Taxi ETL") \
    .getOrCreate()

# Load CSV
df = spark.read.parquet("data/yellow_tripdata_2023-01.parquet")

# Convert timestamp columns
df = df.withColumn("pickup_datetime", to_timestamp("tpep_pickup_datetime")) \
       .withColumn("dropoff_datetime", to_timestamp("tpep_dropoff_datetime"))

# Filter out invalid rows
df_clean = df.filter(
    (col("passenger_count") > 0) &
    (col("trip_distance") > 0) &
    (col("total_amount") > 0)
)

# Add new columns: trip_duration (in minutes)
df_clean = df_clean.withColumn(
    "trip_duration", 
    round((col("dropoff_datetime").cast("long") - col("pickup_datetime").cast("long")) / 60, 2)
)

# Select important columns
df_selected = df_clean.select(
    "pickup_datetime",
    "dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "total_amount",
    "tip_amount",
    "trip_duration"
)

# Convert to Pandas
pdf = df_selected.toPandas()

# Store in PostgreSQL
db_url = "postgresql+psycopg2://airflow:airflow@localhost/nyc_taxi"
engine = create_engine(db_url)
pdf.to_sql("nyc_taxi", con=engine, if_exists="replace", index=False)

spark.stop()
print("ETL job completed and data saved to PostgreSQL.")