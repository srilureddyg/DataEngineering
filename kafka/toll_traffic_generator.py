import threading
import time
import pandas as pd
import pymysql
from pymysql.err import OperationalError
from kafka import KafkaProducer, KafkaConsumer
from kafka.admin import KafkaAdminClient, NewTopic
import json
import random

# ---------- CONFIG ----------
KAFKA_BOOTSTRAP = 'localhost:9092'
TOPIC = 'toll'

MYSQL_HOST = 'localhost'
MYSQL_DB = 'toll_data'
MYSQL_USER = 'toll_user'
MYSQL_PASS = 'toll_pass'
MYSQL_TABLE = 'livetolldata'

# ---------- CREATE KAFKA TOPIC ----------
try:
    admin_client = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP, client_id='admin')
    existing_topics = admin_client.list_topics()
    if TOPIC not in existing_topics:
        topic_list = [NewTopic(name=TOPIC, num_partitions=1, replication_factor=1)]
        admin_client.create_topics(new_topics=topic_list, validate_only=False)
        print(f"Topic '{TOPIC}' created")
    else:
        print(f"Topic '{TOPIC}' already exists")
except Exception as e:
    print(f"Kafka setup error: {e}")
    exit(1)

# ---------- TOLL TRAFFIC GENERATOR ----------
def traffic_generator():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        max_request_size=2000000000  # 2GB
    )
    while True:
        record = {
            'vehicle_id': random.randint(1000, 9999),
            'timestamp': time.strftime("%Y-%m-%d %H:%M:%S"),
            'toll_plaza': random.choice(['A', 'B', 'C']),
            'vehicle_type': random.choice(['Car', 'Truck', 'Bus'])
        }
        try:
            producer.send(TOPIC, value=record)
            print(f"Produced: {record}")
        except Exception as e:
            print(f"Kafka produce error: {e}")
        time.sleep(1)

# ---------- KAFKA CONSUMER TO MYSQL ----------
def consume_to_mysql():
    # Retry until MySQL connection works
    while True:
        try:
            conn = pymysql.connect(host=MYSQL_HOST, user=MYSQL_USER, password=MYSQL_PASS)
            cursor = conn.cursor()
            cursor.execute(f"CREATE DATABASE IF NOT EXISTS {MYSQL_DB}")
            conn.select_db(MYSQL_DB)
            cursor.execute(f"""
                CREATE TABLE IF NOT EXISTS {MYSQL_TABLE} (
                    vehicle_id INT,
                    timestamp DATETIME,
                    toll_plaza VARCHAR(10),
                    vehicle_type VARCHAR(20)
                )
            """)
            conn.commit()
            print("MySQL setup completed")
            break
        except OperationalError as e:
            print(f"MySQL connection failed: {e}, retrying in 5 seconds...")
            time.sleep(5)

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        group_id='toll_reader',
        value_deserializer=lambda x: safe_json_loads(x)
    )

    def safe_json_loads(x):
        try:
            if not x:
                return None
            return json.loads(x.decode('utf-8'))
        except json.JSONDecodeError as e:
            print(f"JSON decode error: {e}, skipping message")
            return None

    for msg in consumer:
        record = msg.value
        if record is None:
            continue  # skip invalid messages
        try:
            cursor.execute(f"""
                INSERT INTO {MYSQL_TABLE} (vehicle_id, timestamp, toll_plaza, vehicle_type)
                VALUES (%s, %s, %s, %s)
            """, (record['vehicle_id'], record['timestamp'], record['toll_plaza'], record['vehicle_type']))
            conn.commit()
            print(f"Inserted into MySQL: {record}")
        except Exception as e:
            print(f"MySQL insert error: {e}")


# ---------- RUN BOTH THREADS ----------
gen_thread = threading.Thread(target=traffic_generator, daemon=True)
cons_thread = threading.Thread(target=consume_to_mysql, daemon=True)

gen_thread.start()
cons_thread.start()

# Keep main thread alive
while True:
    time.sleep(10)
