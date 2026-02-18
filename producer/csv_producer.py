import csv
import json
import time
import os
from kafka import KafkaProducer

# Configuration
KAFKA_BOOTSTRAP_SERVERS = ['kafka:29092']
KAFKA_TOPIC = 'transactions'
CSV_FILE_PATH = '/opt/airflow/datasets/sales.csv'

def json_serializer(data):
    return json.dumps(data).encode("utf-8")

def produce_from_csv():
    # Check if file exists
    if not os.path.exists(CSV_FILE_PATH):
        print(f"Error: File {CSV_FILE_PATH} not found.")
        return

    print(f"Connecting to Kafka at {KAFKA_BOOTSTRAP_SERVERS}...")
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=json_serializer
    )

    print(f"Reading from {CSV_FILE_PATH}...")
    try:
        with open(CSV_FILE_PATH, mode='r') as csv_file:
            csv_reader = csv.DictReader(csv_file)
            
            count = 0
            for row in csv_reader:
                # Type conversion to match existing partial schema if needed
                # CSV reads everything as strings.
                # Spark schema expects: amount (Double), timestamp (Timestamp/String)
                
                try:
                    row['amount'] = float(row['amount'])
                    row['quantity'] = int(row['quantity'])
                    row['unit_price'] = float(row['unit_price'])
                    row['discount'] = float(row['discount'])
                except ValueError:
                    pass # Keep as is or handle error

                # Send to Kafka
                producer.send(KAFKA_TOPIC, row)
                print(f"Sent: {row}")
                count += 1
                
                # Small delay to simulate stream or avoid overwhelming if needed
                time.sleep(0.1) 
                
        producer.flush()
        print(f"Successfully sent {count} records to Kafka topic '{KAFKA_TOPIC}'.")

    except Exception as e:
        print(f"An error occurred: {e}")
    finally:
        producer.close()

if __name__ == "__main__":
    produce_from_csv()
