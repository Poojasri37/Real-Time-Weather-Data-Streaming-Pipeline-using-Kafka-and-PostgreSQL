import json
import time
import psycopg2
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

# ======================
# Kafka Configuration
# ======================
KAFKA_BROKER = "kafka:9092"
TOPIC = "weather"
GROUP_ID = "weather-group"

# ======================
# PostgreSQL Configuration
# ======================
DB_NAME = "weather_db"
DB_USER = "user"
DB_PASSWORD = "password"
DB_HOST = "postgres"
DB_PORT = "5432"

# ======================
# Connect to Kafka (retry loop)
# ======================
consumer = None
while consumer is None:
    try:
        consumer = KafkaConsumer(
            TOPIC,
            bootstrap_servers=[KAFKA_BROKER],
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            group_id=GROUP_ID
        )
        print("✅ Connected to Kafka as consumer")
    except NoBrokersAvailable:
        print("⏳ Kafka not ready, retrying in 5 seconds...")
        time.sleep(5)

# ======================
# Connect to PostgreSQL (retry loop)
# ======================
conn = None
while conn is None:
    try:
        conn = psycopg2.connect(
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD,
            host=DB_HOST,
            port=DB_PORT
        )
        cur = conn.cursor()
        print("✅ Connected to PostgreSQL")
    except Exception as e:
        print(f"⏳ PostgreSQL not ready: {e}")
        time.sleep(5)

# ======================
# Ensure table exists
# ======================
cur.execute("""
    CREATE TABLE IF NOT EXISTS weather_data (
        id SERIAL PRIMARY KEY,
        city TEXT,
        temperature_c REAL,
        humidity INTEGER,
        condition TEXT,
        recorded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )
""")
conn.commit()

# ======================
# Consume Kafka messages and insert into DB
# ======================
for message in consumer:
    try:
        data = message.value

        city = data["city"]
        temperature_c = data["temperature_c"]
        humidity = data["humidity"]
        condition = data["condition"]

        cur.execute(
            """
            INSERT INTO weather_data (city, temperature_c, humidity, condition)
            VALUES (%s, %s, %s, %s)
            """,
            (city, temperature_c, humidity, condition)
        )
        conn.commit()

        print(f"📥 Inserted → {city} | {temperature_c}°C | {humidity}% | {condition}")

    except Exception as e:
        print(f"❌ Error processing message: {e}")
