from kafka import KafkaConsumer
import psycopg2
import psycopg2.errors
import json
import time
import os
from config2 import DATABASE_URL, KAFKA_BROKER_URL, KAFKA_TOPIC_NAME, KAFKA_CONSUMER_GROUP

def run_consumer():
    """A worker that processes orders from a local Kafka and uses Neon for business logic."""
    worker_id = f"Worker-{os.getpid()}"
    print(f"🚦 {worker_id} is starting...")

    try:
        # The connection for a local, unsecured Kafka is much simpler.
        consumer = KafkaConsumer(
            KAFKA_TOPIC_NAME,
            bootstrap_servers=KAFKA_BROKER_URL,
            group_id=KAFKA_CONSUMER_GROUP,
            auto_offset_reset='earliest',
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        db_conn = psycopg2.connect(DATABASE_URL)
        print(f"✅ {worker_id} connected to local Kafka and Neon.")
    except Exception as e:
        print(f"❌ {worker_id} failed to initialize: {e}")
        return

    for message in consumer:
        try:
            order_data = message.value
            order_id = order_data["order_id"]
            
            print(f"\n🚚 {worker_id} picked up order: {order_id}")

            with db_conn.cursor() as cur:
                cur.execute("SELECT quantity FROM inventory WHERE item_id = %s FOR UPDATE;", (order_data["item_id"],))
                stock_result = cur.fetchone()
                
                current_stock = stock_result[0] if stock_result else 0
                status = 'SUCCESS' if current_stock > 0 and current_stock - order_data["quantity_requested"] >=0 else 'FAILED_OUT_OF_STOCK'
                
                try:
                    cur.execute(
                        """
                        INSERT INTO order_processing_log 
                        (order_id, status, item_id, quantity_requested, user_id, worker_id) 
                        VALUES (%s, %s, %s, %s, %s, %s);
                        """,
                        (
                            order_id, status, order_data["item_id"],
                            order_data["quantity_requested"], order_data["user_id"], worker_id
                        )
                    )
                    
                    if status == 'SUCCESS':
                        cur.execute("UPDATE inventory SET quantity = quantity - %s WHERE item_id = %s;", ( order_data["quantity_requested"] , order_data["item_id"],))
                        print(f"✅ SUCCESS: Order {order_id} fulfilled. Logged and stock updated.")
                    else:
                        print(f"❌ FAILED: Order {order_id} not fulfilled. Logged as Out of Stock.")

                except psycopg2.errors.UniqueViolation:
                    db_conn.rollback()
                    print(f"- Ignoring DUPLICATE order: {order_id}")
                    continue
                
                db_conn.commit()

        except Exception as e:
            print(f"An unexpected error occurred in {worker_id}: {e}")
            if db_conn:
                db_conn.rollback()
            time.sleep(2)

if __name__ == "__main__":
    run_consumer()

