import json
import time
import random
from datetime import datetime
import os

def generate_order():
    """Generate a single order record"""
    order_id = random.randint(1000, 9999)
    customer_id = random.randint(100, 500)
    amount = round(random.uniform(10, 500), 2)
    product = random.choice(['Laptop', 'Phone', 'Tablet', 'Headphones', 'Camera'])
    
    return {
        "order_id": order_id,
        "customer_id": customer_id,
        "product": product,
        "amount": amount,
        "timestamp": datetime.now().isoformat()
    }

def create_order_file(batch_number):
    """Create a JSON file with multiple orders"""
    orders = [generate_order() for _ in range(5)]
    
    filename = f"./spark-data/data/input/orders_batch_{batch_number}_{int(time.time())}.json"
    
    with open(filename, 'w') as f:
        for order in orders:
            f.write(json.dumps(order) + '\n')
    
    print(f"Created: {filename}")

if __name__ == "__main__":
    print("Starting order file generator...")
    print("Press Ctrl+C to stop")
    
    batch = 1
    try:
        while True:
            create_order_file(batch)
            batch += 1
            time.sleep(10)  # Generate new file every 10 seconds
    except KeyboardInterrupt:
        print("\nGenerator stopped")
