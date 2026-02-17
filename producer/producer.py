import time
import json
import random
import uuid
from datetime import datetime
from kafka import KafkaProducer
from faker import Faker
import argparse

# Initialize Faker
fake = Faker()

def json_serializer(data):
    return json.dumps(data).encode("utf-8")

# Static Data for Simulation
STORES = [
    {"store_ref_id": uuid.uuid4().hex, "name": "TechHub City Center", "city": "New York"},
    {"store_ref_id": uuid.uuid4().hex, "name": "Gadget World West", "city": "San Francisco"},
    {"store_ref_id": uuid.uuid4().hex, "name": "ElectroMart South", "city": "Austin"},
    {"store_ref_id": uuid.uuid4().hex, "name": "Innovation Station", "city": "Seattle"},
    {"store_ref_id": uuid.uuid4().hex, "name": "Digital Den", "city": "Chicago"}
]

PRODUCTS = [
    {"product_ref_id": uuid.uuid4().hex, "name": "Smartphone X", "category": "Electronics", "price": 899.99},
    {"product_ref_id": uuid.uuid4().hex, "name": "Laptop Pro", "category": "Electronics", "price": 1299.99},
    {"product_ref_id": uuid.uuid4().hex, "name": "Wireless Earbuds", "category": "Audio", "price": 149.50},
    {"product_ref_id": uuid.uuid4().hex, "name": "Smart Watch 5", "category": "Wearables", "price": 299.00},
    {"product_ref_id": uuid.uuid4().hex, "name": "4K Monitor", "category": "Electronics", "price": 350.00},
    {"product_ref_id": uuid.uuid4().hex, "name": "Gaming Mouse", "category": "Accessories", "price": 59.99},
    {"product_ref_id": uuid.uuid4().hex, "name": "Mechanical Keyboard", "category": "Accessories", "price": 120.00},
    {"product_ref_id": uuid.uuid4().hex, "name": "USB-C Hub", "category": "Accessories", "price": 45.00},
    {"product_ref_id": uuid.uuid4().hex, "name": "Running Shoes", "category": "Sports", "price": 89.99},
    {"product_ref_id": uuid.uuid4().hex, "name": "Yoga Mat", "category": "Sports", "price": 25.00}
]

# Generate a pool of customers
CUSTOMERS = []
for _ in range(50):
    CUSTOMERS.append({
        "customer_ref_id": uuid.uuid4().hex,
        "first_name": fake.first_name(),
        "last_name": fake.last_name(),
        "email": fake.email()
    })

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate random transaction data.")
    parser.add_argument("--num-records", type=int, default=0, help="Number of records to generate. 0 for infinite.")
    parser.add_argument("--sleep", type=float, default=1.0, help="Sleep time between records in seconds.")
    parser.add_argument("--bootstrap-server", type=str, default="kafka:29092", help="Kafka bootstrap server.")
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=[args.bootstrap_server],
        value_serializer=json_serializer
    )

    print(f"Starting data generation... Target: {args.num_records if args.num_records > 0 else 'Infinite'}")
    
    count = 0
    while True:
        if args.num_records > 0 and count >= args.num_records:
            break

        store = random.choice(STORES)
        product = random.choice(PRODUCTS)
        customer = random.choice(CUSTOMERS)
        
        transaction_ref_id = uuid.uuid4().hex
        quantity = random.randint(1, 3)
        # 5% chance of discount
        discount = round(product["price"] * 0.1, 2) if random.random() < 0.05 else 0.0
        amount = round((product["price"] * quantity) - discount, 2)

        transaction = {
            "transaction_ref_id": transaction_ref_id,
            "timestamp": datetime.now().isoformat(),
            
            # Dimensions Data (Denormalized in Event)
            "store_ref_id": store["store_ref_id"],
            "store_name": store["name"],
            "store_city": store["city"],
            
            "product_ref_id": product["product_ref_id"],
            "product_name": product["name"],
            "product_category": product["category"],
            "unit_price": product["price"],
            
            "customer_ref_id": customer["customer_ref_id"],
            "customer_first_name": customer["first_name"],
            "customer_last_name": customer["last_name"],
            "customer_email": customer["email"],
            
            # Metrics
            "quantity": quantity,
            "discount": discount,
            "amount": amount
        }
        
        print(f"Sending: {transaction['transaction_ref_id']}")
        producer.send("transactions", transaction)
        count += 1
        
        time.sleep(random.uniform(args.sleep * 0.5, args.sleep * 1.5))
    
    print(f"Generated {count} records.")
