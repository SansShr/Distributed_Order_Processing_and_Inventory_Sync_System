import json
import asyncio
from kafka import KafkaConsumer
from flask import Flask, jsonify
from flask_socketio import SocketIO, emit

app = Flask(__name__)
socketio = SocketIO(app, cors_allowed_origins="*")

# Store order statuses in memory (in production, use Redis or similar)
order_statuses = {}

# Connect to multiple Kafka topics
consumer_stock = KafkaConsumer(
    'stock_updated',
    bootstrap_servers=['kafka:9092'],
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    group_id='notification-service-stock'
)

consumer_payment = KafkaConsumer(
    'payment_confirmed',
    bootstrap_servers=['kafka:9092'],
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    group_id='notification-service-payment'
)

consumer_failed = KafkaConsumer(
    'payment_failed',
    bootstrap_servers=['kafka:9092'],
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    group_id='notification-service-failed'
)

@app.route('/health', methods=['GET'])
def health():
    return jsonify({"status": "healthy", "service": "notification-service"})

@app.route('/orders/<order_id>/status', methods=['GET'])
def get_order_status(order_id):
    status = order_statuses.get(order_id, {"status": "unknown"})
    return jsonify(status)

@socketio.on('connect')
def handle_connect():
    print("Client connected to WebSocket")
    emit('connected', {"message": "Connected to order status updates"})

@socketio.on('subscribe')
def handle_subscribe(data):
    order_id = data.get('order_id')
    if order_id and order_id in order_statuses:
        emit('order_update', order_statuses[order_id])

def process_events(consumer, event_type):
    for message in consumer:
        event = message.value
        order_id = event.get('order_id')
        
        if order_id not in order_statuses:
            order_statuses[order_id] = {"order_id": order_id, "events": []}
        
        order_statuses[order_id]["events"].append({
            "type": event_type,
            "data": event
        })
        order_statuses[order_id]["last_updated"] = event.get('timestamp')
        
        # Determine overall status
        if event_type == 'payment_confirmed':
            order_statuses[order_id]["status"] = "paid"
        elif event_type == 'payment_failed':
            order_statuses[order_id]["status"] = "failed"
        elif event_type == 'stock_updated':
            if event.get('success'):
                order_statuses[order_id]["status"] = "inventory_reserved"
            else:
                order_statuses[order_id]["status"] = "inventory_failed"
        
        print(f"Order {order_id} status updated: {order_statuses[order_id]['status']}")
        
        # Emit WebSocket event
        socketio.emit('order_update', order_statuses[order_id], room=None)

if __name__ == '__main__':
    # Start Kafka consumers in background threads
    import threading
    
    def consume_stock():
        process_events(consumer_stock, 'stock_updated')
    
    def consume_payment():
        process_events(consumer_payment, 'payment_confirmed')
    
    def consume_failed():
        process_events(consumer_failed, 'payment_failed')
    
    threading.Thread(target=consume_stock, daemon=True).start()
    threading.Thread(target=consume_payment, daemon=True).start()
    threading.Thread(target=consume_failed, daemon=True).start()
    
    socketio.run(app, host='0.0.0.0', port=5001)
