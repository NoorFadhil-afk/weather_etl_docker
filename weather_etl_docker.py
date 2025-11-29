import os
import csv
import requests
import pymysql
from datetime import datetime
from prefect import task, flow, get_run_logger
import time

# =========================
# Configuration
# =========================
API_KEY = os.getenv("OPENWEATHER_API_KEY", "afdb473913acc2c000166863bf3311be")
CITY = "Salalah"
DB_HOST = os.getenv("DB_HOST", "mysql")  # Docker service name
DB_USER = os.getenv("DB_USER", "root")
DB_PASSWORD = os.getenv("DB_PASSWORD", "Noor@12345678")
DB_NAME = "weatherdb"
TABLE_NAME = "hourly_weather"
DATA_QUALITY_LOG = "data_quality_log.csv"

# =========================
# Database Connection with Retry
# =========================
def get_db_connection(max_retries=5, retry_delay=5):
    """Connect to database with retry logic for Docker startup"""
    for attempt in range(max_retries):
        try:
            connection = pymysql.connect(
                host=DB_HOST, 
                user=DB_USER, 
                password=DB_PASSWORD,
                connect_timeout=10
            )
            print(f"Successfully connected to MySQL on attempt {attempt + 1}")
            return connection
        except pymysql.err.OperationalError as e:
            print(f"Connection attempt {attempt + 1} failed: {e}")
            if attempt < max_retries - 1:
                print(f"Retrying in {retry_delay} seconds...")
                time.sleep(retry_delay)
            else:
                raise
    return None

# =========================
# Database Setup
# =========================
def create_table():
    connection = get_db_connection()
    cursor = connection.cursor()
    
    # Create database if not exists
    cursor.execute(f"CREATE DATABASE IF NOT EXISTS {DB_NAME};")
    cursor.execute(f"USE {DB_NAME};")
    
    # Create table
    cursor.execute(f"""
        CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
            city VARCHAR(100),
            timestamp DATETIME,
            temperature_c FLOAT,
            humidity INT,
            weather_condition VARCHAR(255),
            feels_like FLOAT,
            PRIMARY KEY(city, timestamp)
        );
    """)
    connection.commit()
    cursor.close()
    connection.close()
    print(f"Database '{DB_NAME}' and table '{TABLE_NAME}' ensured.")

# =========================
# Prefect Tasks
# =========================
@task(retries=3, retry_delay_seconds=10)
def extract_task():
    logger = get_run_logger()
    logger.info(f"Extracting weather data for {CITY}...")
    url = "https://api.openweathermap.org/data/2.5/weather"
    params = {"q": CITY, "appid": API_KEY}
    response = requests.get(url, params=params)
    response.raise_for_status()
    data = response.json()

    timestamp = datetime.utcfromtimestamp(data.get("dt", datetime.utcnow().timestamp()))
    temp_k = data.get("main", {}).get("temp")
    feels_like_k = data.get("main", {}).get("feels_like", temp_k)
    humidity = data.get("main", {}).get("humidity")
    weather_condition = data.get("weather", [{}])[0].get("description", "Unknown")

    missing_fields = [f for f, v in [("temp_k", temp_k), ("humidity", humidity), ("weather_condition", weather_condition)] if v is None]
    if missing_fields:
        with open(DATA_QUALITY_LOG, "a", newline="") as f:
            csv.writer(f).writerow([datetime.utcnow(), CITY, missing_fields])
        logger.warning(f"Missing fields logged: {missing_fields}")

    temp_k = temp_k or 0
    feels_like_k = feels_like_k or temp_k
    humidity = humidity or 0
    weather_condition = weather_condition or "Unknown"

    return {
        "city": CITY,
        "timestamp": timestamp,
        "temperature_k": temp_k,
        "feels_like_k": feels_like_k,
        "humidity": humidity,
        "weather_condition": weather_condition
    }

@task
def transform_task(record):
    logger = get_run_logger()
    temp_c = record["temperature_k"] - 273.15
    feels_like_c = record["feels_like_k"] - 273.15

    transformed = {
        "city": record["city"],
        "timestamp": record["timestamp"],
        "temperature_c": round(temp_c, 2),
        "humidity": record["humidity"],
        "weather_condition": record["weather_condition"],
        "feels_like": round(feels_like_c, 2)
    }

    if temp_c > 50 or transformed["humidity"] > 90:
        logger.warning(f"Extreme weather alert! Temp: {temp_c}°C, Humidity: {transformed['humidity']}%")

    return transformed

@task
def load_task(record):
    logger = get_run_logger()
    connection = pymysql.connect(host=DB_HOST, user=DB_USER, password=DB_PASSWORD, database=DB_NAME)
    cursor = connection.cursor()
    sql = f"""
    REPLACE INTO {TABLE_NAME} (city, timestamp, temperature_c, humidity, weather_condition, feels_like)
    VALUES (%s, %s, %s, %s, %s, %s);
    """
    cursor.execute(sql, (record["city"], record["timestamp"], record["temperature_c"],
                         record["humidity"], record["weather_condition"], record["feels_like"]))
    connection.commit()
    cursor.close()
    connection.close()
    logger.info(f"Record loaded into database for {CITY}.")

# =========================
# ETL Flow
# =========================
@flow(name="hourly-weather-etl-salalah")
def etl_flow():
    create_table()
    record = extract_task()
    transformed = transform_task(record)
    load_task(transformed)

# =========================
# Serve with Schedule (Prefect 3.x)
# =========================
if __name__ == "__main__":
    print("Starting Prefect ETL Flow with hourly schedule...")
    print(f"Database: {DB_NAME}")
    print(f"Table: {TABLE_NAME}")
    print(f"City: {CITY}")
    print("Schedule: Every hour at minute 0")
    
    etl_flow.serve(
        name="hourly-weather-deployment",
        cron="0 * * * *",  # Every hour at minute 0
        tags=["weather", "etl", "salalah"]
    )