import json
import time
import uuid
from kafka import KafkaProducer
from flask import Flask, request, jsonify

app = Flask(__name__)

producer = KafkaProducer(
    bootstrap_servers=['kafka:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

@app.route('/health', methods=['GET'])
def health():
    return jsonify({"status": "healthy", "service": "order-service"})

@app.route('/orders', methods=['POST'])
def create_order():
    data = request.json
    order_id = str(uuid.uuid4())
    
    order_event = {
        "order_id": order_id,
        "customer_id": data.get("customer_id"),
        "items": data.get("items", []),
        "total_amount": data.get("total_amount", 0),
        "status": "placed",
        "timestamp": time.time()
    }
    
    # Publish to Kafka
    producer.send('order_placed', value=order_event)
    producer.flush()
    
    print(f"Order placed: {order_id}")
    return jsonify({"order_id": order_id, "status": "placed"}), 201

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000)
