import json, time, random
from datetime import datetime, timezone
from kafka import KafkaProducer

producer = KafkaProducer(bootstrap_servers="localhost:9092",
                         value_serializer=lambda v: json.dumps(v).encode("utf-8"))
TOPIC = "clickstream"
products = [f"P{1000+i}" for i in range(30)]
users = [f"U{2000+i}" for i in range(200)]
events = ["view","add_to_cart","purchase"]

print("🚀 Producing to", TOPIC)
while True:
    e = {
        "event_time": datetime.now(timezone.utc).isoformat(),
        "user_id": random.choice(users),
        "product_id": random.choice(products),
        "event_type": random.choices(events, weights=[0.75,0.20,0.05])[0],
        "price": round(random.uniform(199, 5999), 2)
    }
    producer.send(TOPIC, e); producer.flush()
    print(e); time.sleep(0.2)
