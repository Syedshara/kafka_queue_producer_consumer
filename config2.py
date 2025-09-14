# --- ⬇️ PASTE YOUR NEON DATABASE URL HERE ⬇️ ---
DATABASE_URL = "postgresql://neondb_owner:npg_mWi5PfheZEs2@ep-winter-fire-a1kh4ssc-pooler.ap-southeast-1.aws.neon.tech/neondb?sslmode=require&channel_binding=require"

# --- Kafka Configuration for Local Docker Setup ---
# This points to the Kafka broker started by our docker-compose file.
KAFKA_BROKER_URL = "localhost:9092"
KAFKA_TOPIC_NAME = "order_topic"
# All our consumers will join this group to work together.
KAFKA_CONSUMER_GROUP = "order_processing_group"


# --- Application Constants ---
INVENTORY_ITEM_ID = "book-456"

