# Distributed Order Processing & Inventory Sync System

A 6-service distributed order processing system with saga-based failure recovery, demonstrating event-driven microservices architecture using Kafka and orchestrated deployment via Docker and Kubernetes.

## Architecture

```
┌─────────────────┐
│  Order Service  │ (Producer)
│  (Flask API)    │
└────────┬────────┘
         │ order_placed
         ▼
┌─────────────────────────────────────────────────────────┐
│                      Kafka Broker                        │
│  Topics: order_placed, stock_updated, payment_confirmed, │
│          payment_failed, compensation_required           │
└────────┬──────────────────────┬────────────────┬─────────┘
         │                      │                │
         ▼                      ▼                ▼
┌─────────────────┐   ┌─────────────────┐  ┌──────────────────┐
│Inventory Service│   │Payment Service  │  │Notification Svc  │
│(Postgres + Kafka)│   │(Kafka Consumer) │  │(WebSocket + Kafka)│
└────────┬────────┘   └────────┬────────┘  └──────────────────┘
         │ stock_updated       │ payment_confirmed/failed
         ▼                     ▼
┌─────────────────────────────────────────────────────────┐
│                  Kafka Broker                            │
└────────────────────────┬────────────────────────────────┘
                         │
                         ▼
              ┌─────────────────────┐
              │  Saga Orchestrator  │
              │  (State Machine)    │
              │  placed → reserved  │
              │  → paid → fulfilled │
              │  (or failed/rollback)│
              └─────────────────────┘
```

## Services

1. **Order Service** - REST API for order placement, publishes `order_placed` events
2. **Inventory Service** - Consumes orders, manages stock in Postgres, publishes `stock_updated`
3. **Payment Service** - Simulates payment processing (90% success rate), publishes `payment_confirmed` or `payment_failed`
4. **Notification Service** - Real-time WebSocket dashboard for order status updates
5. **Saga Orchestrator** - Tracks order state machine, handles compensating transactions for failures

## Quick Start

### Using Docker Compose

```bash
# Start all services
docker-compose up --build

# Place a test order
curl -X POST http://localhost:5000/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customer_id": "CUST001",
    "items": [
      {"product_id": "PROD001", "quantity": 2}
    ],
    "total_amount": 99.99
  }'

# Check order status via WebSocket (use browser or wscat)
# Connect to ws://localhost:5001/socket.io/
```

### Using Kubernetes

```bash
# Build images
docker build -t order-service:latest ./order-service
docker build -t inventory-service:latest ./inventory-service
docker build -t payment-service:latest ./payment-service
docker build -t notification-service:latest ./notification-service
docker build -t saga-orchestrator:latest ./saga-orchestrator

# Apply Kubernetes manifests
kubectl apply -f k8s/configmap.yaml
kubectl apply -f k8s/order-service.yaml
kubectl apply -f k8s/inventory-service.yaml
kubectl apply -f k8s/payment-service.yaml
kubectl apply -f k8s/notification-service.yaml
kubectl apply -f k8s/saga-orchestrator.yaml
```

## Order State Machine

```
placed 
  ├── inventory_reserved (stock successfully decremented)
  │     ├── paid (payment confirmed)
  │     │     └── fulfilled (order complete)
  │     └── payment_failed → failed (trigger restore_inventory compensation)
  └── inventory_failed → failed (trigger cancel_order compensation)
```

## Kafka Topics

- `order_placed` - New orders from Order Service
- `stock_updated` - Inventory reservation results
- `payment_confirmed` - Successful payments
- `payment_failed` - Failed payments
- `compensation_required` - Saga rollback commands

## Consumer Groups

Each service uses independent consumer groups for parallel processing:
- `inventory-service-group`
- `payment-service-group`
- `notification-service-stock`
- `notification-service-payment`
- `notification-service-failed`
- `saga-orchestrator-stock`
- `saga-orchestrator-payment`
- `saga-orchestrator-failed`

## Resume Bullet

> Built a 6-service distributed order processing system with saga-based failure recovery, measured by consistent state across 3 independent Kafka consumer groups, by architecting event-driven microservices in Kafka and orchestrating deployment via Docker and Kubernetes.

## Tech Stack

- **Languages**: Python 3.11
- **Frameworks**: Flask, Flask-SocketIO
- **Message Broker**: Apache Kafka (Confluent)
- **Database**: PostgreSQL
- **Containerization**: Docker, Docker Compose
- **Orchestration**: Kubernetes
- **Patterns**: Event-driven architecture, Saga pattern, CQRS

## Testing the Saga Pattern

The system demonstrates distributed transaction handling:

1. **Happy Path**: Order → Inventory Reserved → Payment Confirmed → Fulfilled
2. **Payment Failure**: Order → Inventory Reserved → Payment Failed → Inventory Restored → Failed
3. **Inventory Failure**: Order → Inventory Insufficient → Order Cancelled → Failed

Monitor the saga orchestrator logs to see state transitions and compensating actions.
