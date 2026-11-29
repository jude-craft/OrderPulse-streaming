import json
import random
import time
import uuid
from confluent_kafka import Producer

producer = Producer({"bootstrap.servers": "localhost:9092"})

USERS = ["jude","hailey","alisa","justin","barack"]
ITEMS = {
    "Margherita Pizza": 850,
    "Chicken Burger": 650,
    "Beef Biryani": 700,
    "Veggie Wrap": 450,
    "Fries": 250,
}

def delivery_report(err, msg):
    if err:
        print(f"Delivery failed: {err}")

try:
    while True:
        item, price = random.choice(list(ITEMS.items()))
        order = {
            "order_id": str(uuid.uuid4()),
            "user": random.choice(USERS),
            "item": item,
            "quantity": random.randint(1,4),
            "unit_price": price,
            "ts":time.time(),
            
        }
        producer.produce(
            topic="orders",
            key=order["user"],
            value=json.dumps(order).encode("utf-8"),
            callback=delivery_report,
        )
        producer.poll(0)
        time.sleep(random.uniform(0.05,0.5))
except KeyboardInterrupt:
    print("Stopping Consumer")
finally:
    producer.flush()