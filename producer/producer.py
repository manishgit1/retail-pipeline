import time
import json
import random
from datetime import datetime
from kafka import KafkaProducer
from faker import Faker

import argparse

# Initialize Faker
fake = Faker()

def json_serializer(data):
    return json.dumps(data).encode("utf-8")

def get_partition(key, all, available):
    return 0

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate random transaction data.")
    parser.add_argument("--num-records", type=int, default=0, help="Number of records to generate. 0 for infinite.")
    parser.add_argument("--sleep", type=float, default=1.0, help="Sleep time between records in seconds.")
    parser.add_argument("--bootstrap-server", type=str, default="kafka:29092", help="Kafka bootstrap server.")
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=[args.bootstrap_server],
        value_serializer=json_serializer
        # partitioner=get_partition
    )

    print(f"Starting data generation... Target: {args.num_records if args.num_records > 0 else 'Infinite'}")
    
    count = 0
    while True:
        if args.num_records > 0 and count >= args.num_records:
            break

        transaction = {
            "transaction_id": fake.uuid4(),
            "first_name": fake.first_name(),
            "last_name": fake.last_name(),
            "category": random.choice(["Electronics", "Clothing", "Home", "Books", "Sports"]),
            "amount": round(random.uniform(10.0, 500.0), 2),
            "timestamp": datetime.now().isoformat()
        }
        
        print(f"Sending: {transaction}")
        producer.send("transactions", transaction)
        count += 1
        
        # Simulate real-time delay
        time.sleep(random.uniform(args.sleep * 0.5, args.sleep * 1.5))
    
    print(f"Generated {count} records.")
