import json
import time
import random
from kafka import KafkaConsumer, KafkaProducer

consumer = KafkaConsumer(
    'order_placed',
    bootstrap_servers=['kafka:9092'],
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    group_id='payment-service-group'
)

producer = KafkaProducer(
    bootstrap_servers=['kafka:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("Payment service started, waiting for orders...")

for message in consumer:
    order = message.value
    print(f"Processing payment for order: {order['order_id']}")
    
    order_id = order['order_id']
    total_amount = order.get('total_amount', 0)
    
    # Simulate payment processing (90% success rate)
    payment_success = random.random() > 0.1
    
    time.sleep(1)  # Simulate processing delay
    
    if payment_success:
        payment_event = {
            "order_id": order_id,
            "amount": total_amount,
            "status": "confirmed",
            "transaction_id": f"TXN-{random.randint(10000, 99999)}",
            "timestamp": time.time()
        }
        producer.send('payment_confirmed', value=payment_event)
        print(f"Payment confirmed for order {order_id}")
    else:
        payment_event = {
            "order_id": order_id,
            "amount": total_amount,
            "status": "failed",
            "reason": "Payment declined",
            "timestamp": time.time()
        }
        producer.send('payment_failed', value=payment_event)
        print(f"Payment failed for order {order_id}")
    
    producer.flush()
