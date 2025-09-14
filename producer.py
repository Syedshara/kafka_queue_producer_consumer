import redis
import uuid
import json
import time
import threading
import random
from config import REDIS_URL, QUEUE_NAME, INVENTORY_ITEM_ID

def create_order(redis_client, order_number):
    """
    Creates a single order with a user_id and pushes it to Redis.
    """
    try:
        order_id = str(uuid.uuid4())
        user_id = f"user-{random.randint(100, 999)}"
        
        message = {
            "order_id": order_id,
            "item_id": INVENTORY_ITEM_ID,
            "quantity_requested": random.randint(1,5),
            "user_id": user_id
        }
        
        redis_client.lpush(QUEUE_NAME, json.dumps(message))
        print(f"📦 Thread-{order_number:02d} produced order for {user_id} [{order_id}]")
        
    except Exception as e:
        print(f"Error in thread {order_number}: {e}")

def run_concurrent_producer():
    """
    Simulates creating 20 orders concurrently using threads.
    """
    print("🚀 Starting concurrent producer...")
    redis_client = redis.from_url(REDIS_URL)
    redis_client.ping()
    print("✅ Connected to Redis Cloud.")

    threads = []
    num_orders = 20
    print(f"Spawning {num_orders} threads to create orders...")

    for i in range(num_orders):
        thread = threading.Thread(target=create_order, args=(redis_client, i + 1))
        threads.append(thread)
        thread.start()

    for thread in threads:
        thread.join()

    print(f"\n✅ All {num_orders} orders have been sent to the queue.")

if __name__ == "__main__":
    run_concurrent_producer()