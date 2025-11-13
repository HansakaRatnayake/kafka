import json

from confluent_kafka import Consumer, Producer

consumer_config = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "my-group",
    "auto.offset.reset": "earliest",
}

consumer = Consumer(consumer_config)

consumer.subscribe(["orders"])

print(f"🟢 Listening for messages on {consumer_config['bootstrap.servers']}")


try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"🔴 Consumer error: {msg.error()}")
            continue

        value = msg.value().decode("utf-8")
        order = json.loads(value)
        print(f"📦 Received order: {order['quantity']}  x {order['item']} from {order['user']}")
except KeyboardInterrupt:
        print("\n🔴 Stopping consumer")
finally:
    consumer.close()

