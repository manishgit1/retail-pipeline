import csv
import uuid
import random
from datetime import datetime
import faker

fake = faker.Faker()

# Static Data (Same as producer.py)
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

CUSTOMERS = []
for _ in range(50):
    CUSTOMERS.append({
        "customer_ref_id": uuid.uuid4().hex,
        "first_name": fake.first_name(),
        "last_name": fake.last_name(),
        "email": fake.email()
    })

def generate_csv(filename="datasets/sales.csv", num_records=100):
    header = [
        "transaction_ref_id", "store_ref_id", "store_name", "store_city",
        "product_ref_id", "product_name", "product_category", "unit_price",
        "customer_ref_id", "customer_first_name", "customer_last_name", "customer_email",
        "quantity", "discount", "amount", "timestamp"
    ]
    
    with open(filename, mode='w', newline='') as file:
        writer = csv.DictWriter(file, fieldnames=header)
        writer.writeheader()
        
        for _ in range(num_records):
            store = random.choice(STORES)
            product = random.choice(PRODUCTS)
            customer = random.choice(CUSTOMERS)
            
            quantity = random.randint(1, 3)
            discount = round(product["price"] * 0.1, 2) if random.random() < 0.05 else 0.0
            amount = round((product["price"] * quantity) - discount, 2)
            
            row = {
                "transaction_ref_id": uuid.uuid4().hex,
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
                "quantity": quantity,
                "discount": discount,
                "amount": amount,
                "timestamp": datetime.now().isoformat()
            }
            writer.writerow(row)
            
    print(f"Generated {num_records} records to {filename}")

if __name__ == "__main__":
    generate_csv("/home/manish/Desktop/data-project/datasets/sales.csv")
