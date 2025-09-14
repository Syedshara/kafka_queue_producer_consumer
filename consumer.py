import redis
import psycopg2
import psycopg2.errors
import json
import time
import os
from config import REDIS_URL, DATABASE_URL, QUEUE_NAME

def run_consumer():
    """
    A worker that uses a full audit log for idempotency and analytics.
    """
    worker_id = f"Worker-{os.getpid()}"
    print(f"🚦 {worker_id} is starting...")

    redis_client = redis.from_url(REDIS_URL)
    db_conn = psycopg2.connect(DATABASE_URL)
    print(f"✅ {worker_id} connected to Redis Cloud and Neon.")

    while True:
        try:
            _, message_json = redis_client.brpop(QUEUE_NAME, timeout=0)
            message = json.loads(message_json)
            order_id = message["order_id"]
            
            print(f"\n🚚 {worker_id} picked up order: {order_id}")

            with db_conn.cursor() as cur:
                # 1. Lock the inventory row to prevent race conditions.
                cur.execute(
                    "SELECT quantity FROM inventory WHERE item_id = %s FOR UPDATE;",
                    (message["item_id"],)
                )
                stock_result = cur.fetchone()
                
                # 2. Determine the status based on current stock.
                current_stock = stock_result[0] if stock_result else 0
                status = 'SUCCESS' if current_stock > 0 else 'FAILED_OUT_OF_STOCK'
                
                try:
                    # 3. ATTEMPT TO LOG THE TRANSACTION. This is our idempotency check.
                    # We log every attempt, regardless of success or failure.
                    cur.execute(
                        """
                        INSERT INTO order_processing_log 
                        (order_id, status, item_id, quantity_requested, user_id, worker_id) 
                        VALUES (%s, %s, %s, %s, %s, %s);
                        """,
                        (
                            order_id,
                            status,
                            message["item_id"],
                            message["quantity_requested"],
                            message["user_id"],
                            worker_id
                        )
                    )
                    
                    # 4. If the log was successful AND the status is SUCCESS, update inventory.
                    if status == 'SUCCESS':
                        cur.execute(
                            "UPDATE inventory SET quantity = quantity - 1 WHERE item_id = %s;",
                            (message["item_id"],)
                        )
                        print(f"✅ SUCCESS: Order {order_id} fulfilled. Logged and stock updated.")
                    else:
                        # The log entry was made with FAILED status, no need to update inventory.
                        print(f"❌ FAILED: Order {order_id} not fulfilled. Logged as Out of Stock.")

                except psycopg2.errors.UniqueViolation:
                    # 5. If the INSERT fails, we've already processed this order. Ignore.
                    db_conn.rollback()
                    print(f"- Ignoring DUPLICATE order: {order_id}")
                    continue
                
                # 6. Commit the transaction to save both the log and the inventory update (if any).
                db_conn.commit()

        except Exception as e:
            print(f"An unexpected error occurred in {worker_id}: {e}")
            if db_conn:
                db_conn.rollback()
            time.sleep(2)

if __name__ == "__main__":
    run_consumer()