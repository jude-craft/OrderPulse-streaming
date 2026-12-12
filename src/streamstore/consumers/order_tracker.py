import json
from confluent_kafka import Consumer

consumer_config = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "order-tracker",
    "auto.offset.reset":"earliest"
}


consumer = Consumer(consumer_config)

consumer.subscribe(["orders"])

print("Consumer is running and subscribed to orders topic")

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("Error:", msg.error())
            continue
        
        value = msg.value().decode("utf-8")
        order = json.loads(value)
        items = ", ".join(f"{i['quantity']} x {i['name']}" for i in order["items"])
        print(f"{order['restaurant']['name']} | {order['customer']['customer_id']} | {items} | KES {order['total_amount']}")
except KeyboardInterrupt:
    print("\n Stopping consumer")
    
finally:
    consumer.close()
    
    
    