import psycopg2
from config import DATABASE_URL, INVENTORY_ITEM_ID

def setup_database():
    """Connects to Neon Cloud and sets up the real-world log and inventory tables."""
    print("Connecting to Neon database...")
    if "user:password" in DATABASE_URL:
        print("\n🛑 STOP: Please paste your actual cloud URLs into config.py before running.")
        return
        
    conn = psycopg2.connect(DATABASE_URL)
    cur = conn.cursor()
    print("Connection successful.")

    print("Dropping old tables (if they exist) for a clean start...")
    cur.execute("DROP TABLE IF EXISTS inventory;")
    cur.execute("DROP TABLE IF EXISTS order_processing_log;")

    print("Creating 'inventory' table...")
    cur.execute("""
        CREATE TABLE inventory (
            item_id VARCHAR(255) PRIMARY KEY,
            quantity INTEGER NOT NULL CHECK (quantity >= 0)
        );
    """)

    print("Creating 'order_processing_log' table for full audit trail...")
    cur.execute("""
        CREATE TABLE order_processing_log (
            order_id VARCHAR(255) PRIMARY KEY,
            status VARCHAR(50) NOT NULL,
            item_id VARCHAR(255) NOT NULL,
            quantity_requested INTEGER NOT NULL,
            user_id VARCHAR(255),
            processed_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            worker_id VARCHAR(100)
        );
    """)

    print(f"Inserting initial stock for '{INVENTORY_ITEM_ID}' (10 items)...")
    cur.execute(
        "INSERT INTO inventory (item_id, quantity) VALUES (%s, 10);",
        (INVENTORY_ITEM_ID,)
    )

    conn.commit()
    cur.close()
    conn.close()
    print("\n✅ Database setup on Neon is complete with real-world tables.")

if __name__ == "__main__":
    setup_database()