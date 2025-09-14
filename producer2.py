from kafka import KafkaProducer
import uuid
import json
import time
import threading
import random
from config2 import KAFKA_BROKER_URL, KAFKA_TOPIC_NAME, INVENTORY_ITEM_ID

def create_order(producer, order_number):
    """Creates a single order and sends it to the Kafka topic."""
    try:
        order_id = str(uuid.uuid4())
        user_id = f"user-{random.randint(100, 999)}"
        message = {
            "order_id": order_id, "item_id": INVENTORY_ITEM_ID,
            "quantity_requested": random.randint(1,5), "user_id": user_id
        }
        message_bytes = json.dumps(message).encode('utf-8')
        producer.send(KAFKA_TOPIC_NAME, value=message_bytes)
        print(f"📦 Thread-{order_number:02d} produced order for {user_id} [{order_id}]")
    except Exception as e:
        print(f"Error in thread {order_number}: {e}")

def run_concurrent_producer():
    """Connects to local Kafka and produces messages concurrently."""
    print("🚀 Starting Kafka producer for local Docker...")
    try:
        # The connection for a local, unsecured Kafka is much simpler.
        producer = KafkaProducer(bootstrap_servers=KAFKA_BROKER_URL)
        print("✅ Connected to local Kafka broker.")
    except Exception as e:
        print(f"❌ Could not connect to Kafka: {e}")
        return

    threads = []
    num_orders = 20
    print(f"Spawning {num_orders} threads to create orders...")
    for i in range(num_orders):
        thread = threading.Thread(target=create_order, args=(producer, i + 1))
        threads.append(thread)
        thread.start()

    for thread in threads:
        thread.join()

    producer.flush()
    producer.close()
    print(f"\n✅ All {num_orders} orders have been sent to the local Kafka topic.")

if __name__ == "__main__":
    run_concurrent_producer()

