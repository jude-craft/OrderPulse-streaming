"""Continuous order simulator for OrderPulse (Nairobi food delivery)."""
import argparse
import json
import math
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from streamstore.config import KAFKA_BOOTSTRAP as BOOTSTRAP_SERVERS, ORDERS_TOPIC as TOPIC

NUM_PARTITIONS = 3
NUM_CUSTOMERS = 300
LATE_EVENT_PROBABILITY = 0.03   # share of events that arrive late
STATS_EVERY = 20                # print a progress line every N orders


# Reference data (approximate coordinates, illustrative prices in whole KES)

AREAS = {
    "Westlands": (-1.2676, 36.8108),
    "Kilimani": (-1.2921, 36.7872),
    "CBD": (-1.2864, 36.8172),
    "Karen": (-1.3197, 36.7073),
    "Lavington": (-1.2800, 36.7700),
    "Kileleshwa": (-1.2780, 36.7800),
    "Eastleigh": (-1.2750, 36.8500),
    "South B": (-1.3100, 36.8330),
    "Parklands": (-1.2630, 36.8180),
    "Roysambu": (-1.2190, 36.8870),
    "Langata": (-1.3500, 36.7500),
}

# menu entries: (name, category, unit_price)
RESTAURANTS = [
    {
        "restaurant_id": "R001", "name": "Kilimani Grill House",
        "cuisine": "Kenyan Grill", "area": "Kilimani",
        "popularity": 15, "prep_minutes": 25,
        "menu": [
            ("Goat Nyama Choma (500g)", "Mains", 1200),
            ("Beef Nyama Choma (500g)", "Mains", 900),
            ("Half Chicken Choma", "Mains", 950),
            ("Ugali", "Sides", 100),
            ("Kachumbari", "Sides", 150),
            ("Chips", "Sides", 250),
            ("Soda 500ml", "Drinks", 120),
        ],
    },
    {
        "restaurant_id": "R002", "name": "Westlands Pizza Co.",
        "cuisine": "Italian", "area": "Westlands",
        "popularity": 14, "prep_minutes": 22,
        "menu": [
            ("Margherita Pizza", "Mains", 1100),
            ("Pepperoni Pizza", "Mains", 1350),
            ("BBQ Chicken Pizza", "Mains", 1450),
            ("Garlic Bread", "Sides", 400),
            ("Chicken Wings (6pc)", "Sides", 650),
            ("Soda 500ml", "Drinks", 120),
            ("Fresh Juice", "Drinks", 300),
        ],
    },
    {
        "restaurant_id": "R003", "name": "Mama Njeri's Kitchen",
        "cuisine": "Kenyan Home Cooking", "area": "Parklands",
        "popularity": 18, "prep_minutes": 20,
        "menu": [
            ("Beef Pilau", "Mains", 450),
            ("Githeri Special", "Mains", 350),
            ("Ugali Sukuma & Beef Stew", "Mains", 400),
            ("Mukimo & Stew", "Mains", 420),
            ("Chapati (2pc)", "Sides", 100),
            ("Kachumbari", "Sides", 100),
            ("Masala Tea", "Drinks", 100),
        ],
    },
    {
        "restaurant_id": "R004", "name": "Swahili Plate",
        "cuisine": "Swahili", "area": "Lavington",
        "popularity": 8, "prep_minutes": 30,
        "menu": [
            ("Coconut Fish Curry", "Mains", 950),
            ("Chicken Biryani", "Mains", 750),
            ("Mahamri (4pc)", "Sides", 200),
            ("Samosa (3pc)", "Sides", 200),
            ("Tamarind Juice", "Drinks", 250),
            ("Passion Juice", "Drinks", 250),
        ],
    },
    {
        "restaurant_id": "R005", "name": "Eastleigh Biryani House",
        "cuisine": "Somali & Biryani", "area": "Eastleigh",
        "popularity": 14, "prep_minutes": 25,
        "menu": [
            ("Chicken Biryani", "Mains", 650),
            ("Mutton Biryani", "Mains", 850),
            ("Beef Suqaar & Rice", "Mains", 700),
            ("Sambusa (3pc)", "Sides", 150),
            ("Spiced Tea", "Drinks", 100),
            ("Mango Juice", "Drinks", 200),
        ],
    },
    {
        "restaurant_id": "R006", "name": "Karen Burger Lab",
        "cuisine": "Burgers", "area": "Karen",
        "popularity": 12, "prep_minutes": 20,
        "menu": [
            ("Classic Beef Burger", "Mains", 850),
            ("Crispy Chicken Burger", "Mains", 800),
            ("Double Cheese Burger", "Mains", 1100),
            ("Cheese Fries", "Sides", 450),
            ("Onion Rings", "Sides", 350),
            ("Milkshake", "Drinks", 500),
            ("Soda 500ml", "Drinks", 120),
        ],
    },
    {
        "restaurant_id": "R007", "name": "CBD Chapo Corner",
        "cuisine": "Street Food", "area": "CBD",
        "popularity": 12, "prep_minutes": 12,
        "menu": [
            ("Chapati Beans", "Mains", 150),
            ("Chapati Madondo", "Mains", 180),
            ("Smokie Pasua & Kachumbari", "Mains", 120),
            ("Mandazi (4pc)", "Sides", 100),
            ("Boiled Eggs (2pc)", "Sides", 60),
            ("Masala Tea", "Drinks", 80),
        ],
    },
    {
        "restaurant_id": "R008", "name": "Kileleshwa Green Bowl",
        "cuisine": "Healthy", "area": "Kileleshwa",
        "popularity": 7, "prep_minutes": 15,
        "menu": [
            ("Chicken Caesar Salad", "Mains", 750),
            ("Quinoa Veggie Bowl", "Mains", 850),
            ("Avocado Toast", "Mains", 600),
            ("Sweet Potato Wedges", "Sides", 350),
            ("Green Smoothie", "Drinks", 450),
            ("Fresh Juice", "Drinks", 300),
        ],
    },
]

SEGMENT_ORDER_WEIGHT = {"new": 1, "regular": 3, "vip": 6}


def build_menus(restaurants):
    """Turn menu tuples into dicts with a stable item_id per restaurant."""
    for r in restaurants:
        r["menu"] = [
            {
                "item_id": f"{r['restaurant_id']}-{i:02d}",
                "name": name,
                "category": category,
                "unit_price": price,
            }
            for i, (name, category, price) in enumerate(r["menu"], start=1)
        ]


def build_customers(n):
    """Create a fixed customer base. Seeded so IDs and attributes are the
    same on every run, like a real customer table."""
    rng = random.Random(7)
    customers = []
    for i in range(1, n + 1):
        customers.append({
            "customer_id": f"C{i:04d}",
            "segment": rng.choices(["new", "regular", "vip"], weights=[25, 55, 20])[0],
            "area": rng.choice(list(AREAS)),
        })
    return customers



# Order generation

def distance_km(a, b):
    """Haversine distance between two (lat, lon) points."""
    lat1, lon1, lat2, lon2 = map(math.radians, (*a, *b))
    h = (math.sin((lat2 - lat1) / 2) ** 2
         + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2)
    return 2 * 6371 * math.asin(math.sqrt(h))


def build_basket(restaurant):
    """1-4 distinct items, always including at least one main."""
    menu = restaurant["menu"]
    chosen = [random.choice([m for m in menu if m["category"] == "Mains"])]
    pool = [m for m in menu if m not in chosen]
    extras = random.choices([0, 1, 2, 3], weights=[35, 35, 20, 10])[0]
    chosen += random.sample(pool, min(extras, len(pool)))
    return [
        {**m, "quantity": random.choices([1, 2, 3], weights=[70, 22, 8])[0]}
        for m in chosen
    ]


def generate_order(customers, customer_weights, restaurants, restaurant_weights):
    customer = random.choices(customers, weights=customer_weights)[0]
    restaurant = random.choices(restaurants, weights=restaurant_weights)[0]
    items = build_basket(restaurant)

    # Delivery: road distance is longer than the straight line.
    straight = distance_km(AREAS[restaurant["area"]], AREAS[customer["area"]])
    distance = round(max(0.8, straight * 1.3 + random.uniform(0.2, 1.0)), 1)
    delivery_fee = int(round(80 + 25 * distance, -1))
    eta_minutes = restaurant["prep_minutes"] + round(distance * 3) + random.randint(3, 8)

    subtotal = sum(i["quantity"] * i["unit_price"] for i in items)

    # Event time is when the order happened. A few events arrive late
    # (e.g. a rider's phone on a weak network), so event time lags behind.
    event_time = datetime.now(timezone.utc)
    if random.random() < LATE_EVENT_PROBABILITY:
        event_time -= timedelta(seconds=random.randint(20, 120))

    return {
        "order_id": str(uuid.uuid4()),
        "event_time": event_time.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "customer": customer,
        "restaurant": {
            "restaurant_id": restaurant["restaurant_id"],
            "name": restaurant["name"],
            "cuisine": restaurant["cuisine"],
            "area": restaurant["area"],
        },
        "items": items,
        "currency": "KES",
        "subtotal": subtotal,
        "delivery_fee": delivery_fee,
        "total_amount": subtotal + delivery_fee,
        "payment_method": random.choices(["mpesa", "card", "cash"], weights=[65, 20, 15])[0],
        "platform": random.choices(["android", "ios", "web"], weights=[60, 25, 15])[0],
        "delivery_distance_km": distance,
        "estimated_delivery_minutes": eta_minutes,
    }



# Kafka plumbing

def ensure_topic():
    """Create the topic with several partitions if it doesn't exist yet."""
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    futures = admin.create_topics(
        [NewTopic(TOPIC, num_partitions=NUM_PARTITIONS, replication_factor=1)]
    )
    for topic, future in futures.items():
        try:
            future.result()
            print(f"Created topic '{topic}' with {NUM_PARTITIONS} partitions")
        except KafkaException as e:
            if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


def main():
    parser = argparse.ArgumentParser(description="StreamStore order simulator")
    parser.add_argument("--rate", type=float, default=2.0,
                        help="average orders per second (default: 2)")
    args = parser.parse_args()

    build_menus(RESTAURANTS)
    customers = build_customers(NUM_CUSTOMERS)
    customer_weights = [SEGMENT_ORDER_WEIGHT[c["segment"]] for c in customers]
    restaurant_weights = [r["popularity"] for r in RESTAURANTS]

    ensure_topic()
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "enable.idempotence": True,   # retries can't create duplicates
        "linger.ms": 20,              # small wait so messages batch together
    })

    stats = {"delivered": 0, "failed": 0}

    def on_delivery(err, msg):
        if err:
            stats["failed"] += 1
            print(f"Delivery failed: {err}")
        else:
            stats["delivered"] += 1

    sent = 0
    start = time.time()
    print(f"Producing to '{TOPIC}' at ~{args.rate} orders/sec. Ctrl+C to stop.")
    try:
        while True:
            order = generate_order(customers, customer_weights,
                                   RESTAURANTS, restaurant_weights)
            try:
                producer.produce(
                    topic=TOPIC,
                    key=order["restaurant"]["restaurant_id"],
                    value=json.dumps(order).encode("utf-8"),
                    callback=on_delivery,
                )
            except BufferError:
                producer.poll(1)      # local queue is full: let it drain
                continue
            producer.poll(0)          # serve delivery callbacks
            sent += 1
            if sent % STATS_EVERY == 0:
                elapsed = time.time() - start
                print(f"sent={sent} delivered={stats['delivered']} "
                      f"failed={stats['failed']} rate={sent / elapsed:.1f}/s")
            # Random gaps between orders (a Poisson arrival process)
            time.sleep(random.expovariate(args.rate))
    except KeyboardInterrupt:
        print("\nStopping producer")
    finally:
        producer.flush()


if __name__ == "__main__":
    main()