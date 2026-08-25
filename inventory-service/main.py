import json
import time
from kafka import KafkaConsumer, KafkaProducer
import psycopg2
from psycopg2 import sql

# Database connection
conn = psycopg2.connect(
    host="postgres",
    database="inventorydb",
    user="postgres",
    password="postgres"
)
conn.autocommit = True

consumer = KafkaConsumer(
    'order_placed',
    bootstrap_servers=['kafka:9092'],
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    group_id='inventory-service-group'
)

producer = KafkaProducer(
    bootstrap_servers=['kafka:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Initialize inventory table
cur = conn.cursor()
cur.execute("""
    CREATE TABLE IF NOT EXISTS inventory (
        product_id VARCHAR(255) PRIMARY KEY,
        stock INTEGER DEFAULT 0
    )
""")
# Seed some inventory
cur.execute("INSERT INTO inventory (product_id, stock) VALUES ('PROD001', 100) ON CONFLICT DO NOTHING")
cur.execute("INSERT INTO inventory (product_id, stock) VALUES ('PROD002', 50) ON CONFLICT DO NOTHING")
cur.close()

print("Inventory service started, waiting for orders...")

for message in consumer:
    order = message.value
    print(f"Processing order: {order['order_id']}")
    
    order_id = order['order_id']
    items = order.get('items', [])
    
    success = True
    updated_items = []
    
    try:
        cur = conn.cursor()
        for item in items:
            product_id = item.get('product_id')
            quantity = item.get('quantity', 1)
            
            # Check and decrement stock
            cur.execute("SELECT stock FROM inventory WHERE product_id = %s", (product_id,))
            row = cur.fetchone()
            
            if row and row[0] >= quantity:
                cur.execute(
                    "UPDATE inventory SET stock = stock - %s WHERE product_id = %s",
                    (quantity, product_id)
                )
                updated_items.append({"product_id": product_id, "quantity": quantity, "status": "reserved"})
            else:
                success = False
                updated_items.append({"product_id": product_id, "quantity": quantity, "status": "insufficient_stock"})
                break
        
        cur.close()
        
        # Publish stock_updated event
        stock_event = {
            "order_id": order_id,
            "items": updated_items,
            "success": success,
            "timestamp": time.time()
        }
        producer.send('stock_updated', value=stock_event)
        producer.flush()
        print(f"Stock updated for order {order_id}: {success}")
        
    except Exception as e:
        print(f"Error processing order: {e}")
        # Publish failure event
        stock_event = {
            "order_id": order_id,
            "items": [],
            "success": False,
            "error": str(e),
            "timestamp": time.time()
        }
        producer.send('stock_updated', value=stock_event)
        producer.flush()
