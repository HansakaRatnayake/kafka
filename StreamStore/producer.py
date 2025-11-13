import json
import uuid

from confluent_kafka import Producer

producer_config = {
    'bootstrap.servers': 'localhost:9092',
}

producer = Producer(producer_config)

def delivery_callback(err, msg):
    if err:
        print(f"Message delivery failed: {err}")
    else:
        print(f"Delivered: {msg.value().decode("utf-8")}")
        print(f"Delivered to: {msg.topic()} topic - partition : {msg.partition()} - offset : {msg.offset()}")

order = {
    "order_id": str(uuid.uuid4()),
    "user": "Michel",
    "item": "Chicken burger",
    "quantity": 3,
}

value = json.dumps(order).encode("utf-8")

producer.produce(
    topic="orders",
    value=value,
    callback=delivery_callback,
)

producer.flush()