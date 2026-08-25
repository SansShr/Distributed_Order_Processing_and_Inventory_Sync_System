import json
import time
from kafka import KafkaConsumer, KafkaProducer

consumer_stock = KafkaConsumer(
    'stock_updated',
    bootstrap_servers=['kafka:9092'],
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    group_id='saga-orchestrator-stock'
)

consumer_payment_confirmed = KafkaConsumer(
    'payment_confirmed',
    bootstrap_servers=['kafka:9092'],
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    group_id='saga-orchestrator-payment'
)

consumer_payment_failed = KafkaConsumer(
    'payment_failed',
    bootstrap_servers=['kafka:9092'],
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    group_id='saga-orchestrator-failed'
)

producer = KafkaProducer(
    bootstrap_servers=['kafka:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Order state machine
order_states = {}

def get_or_create_order_state(order_id):
    if order_id not in order_states:
        order_states[order_id] = {
            "order_id": order_id,
            "state": "placed",
            "events": [],
            "compensating_actions": []
        }
    return order_states[order_id]

def transition_state(order_id, new_state):
    state = get_or_create_order_state(order_id)
    old_state = state["state"]
    state["state"] = new_state
    state["last_updated"] = time.time()
    print(f"Order {order_id}: {old_state} -> {new_state}")
    return state

def publish_compensation_event(order_id, compensation_type, details):
    """Publish compensation event for saga rollback"""
    compensation_event = {
        "order_id": order_id,
        "compensation_type": compensation_type,
        "details": details,
        "timestamp": time.time()
    }
    producer.send('compensation_required', value=compensation_event)
    producer.flush()
    print(f"Compensation required for order {order_id}: {compensation_type}")

def handle_stock_updated(event):
    order_id = event.get('order_id')
    success = event.get('success', False)
    
    state = get_or_create_order_state(order_id)
    state["events"].append({"type": "stock_updated", "data": event})
    
    if success:
        if state["state"] == "placed":
            transition_state(order_id, "inventory_reserved")
            # Store compensation action for inventory rollback
            state["compensating_actions"].append({
                "type": "restore_inventory",
                "items": event.get('items', [])
            })
    else:
        transition_state(order_id, "inventory_failed")
        # Trigger payment compensation if needed
        publish_compensation_event(order_id, "cancel_order", {"reason": "inventory_unavailable"})

def handle_payment_confirmed(event):
    order_id = event.get('order_id')
    
    state = get_or_create_order_state(order_id)
    state["events"].append({"type": "payment_confirmed", "data": event})
    
    if state["state"] == "inventory_reserved":
        transition_state(order_id, "paid")
        # Store compensation action for refund
        state["compensating_actions"].append({
            "type": "refund_payment",
            "transaction_id": event.get('transaction_id')
        })
        # Move to fulfilled (in real system, would wait for shipping)
        transition_state(order_id, "fulfilled")
        print(f"Order {order_id} completed successfully!")

def handle_payment_failed(event):
    order_id = event.get('order_id')
    
    state = get_or_create_order_state(order_id)
    state["events"].append({"type": "payment_failed", "data": event})
    
    if state["state"] in ["placed", "inventory_reserved"]:
        transition_state(order_id, "payment_failed")
        
        # Trigger compensation for inventory if already reserved
        if state["state"] == "inventory_reserved":
            for action in state.get("compensating_actions", []):
                if action["type"] == "restore_inventory":
                    publish_compensation_event(order_id, "restore_inventory", action["details"])
        
        transition_state(order_id, "failed")
        print(f"Order {order_id} failed due to payment failure")

print("Saga orchestrator started, monitoring events...")

# Process events from all topics
import threading

def consume_stock():
    for message in consumer_stock:
        handle_stock_updated(message.value)

def consume_payment_confirmed():
    for message in consumer_payment_confirmed:
        handle_payment_confirmed(message.value)

def consume_payment_failed():
    for message in consumer_payment_failed:
        handle_payment_failed(message.value)

threading.Thread(target=consume_stock, daemon=True).start()
threading.Thread(target=consume_payment_confirmed, daemon=True).start()
threading.Thread(target=consume_payment_failed, daemon=True).start()

# Keep the main thread alive
while True:
    time.sleep(1)
