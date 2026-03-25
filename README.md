# kafka-event-demo

Proof-of-concept of an event-driven microservices architecture using Apache Kafka as the central message bus. Simulates an e-commerce order workflow where independent Node.js services communicate exclusively through Kafka topics — no direct HTTP calls between services.

## Architecture

```
POST /orders
    └─► order-api            publishes  order.created        → orders-topic
            └─► inventory-service  publishes  inventory.reserved  → inventory-topic
                    └─► payment-service    publishes  payment.completed   → payments-topic
                                └─► notification-service  (terminal: writes notifications.log)
                                         ▲
                            audit-service (parallel: consumes all 3 topics, writes audit.log)
```

### Services

| Service                | Consumes                                              | Produces            |
|------------------------|-------------------------------------------------------|---------------------|
| `order-api`            | —                                                     | `orders-topic`      |
| `inventory-service`    | `orders-topic`                                        | `inventory-topic`   |
| `payment-service`      | `inventory-topic`                                     | `payments-topic`    |
| `notification-service` | `payments-topic`                                      | —                   |
| `audit-service`        | `orders-topic`, `inventory-topic`, `payments-topic`   | —                   |

### Event schema

All events share a common envelope:

```json
{
  "eventId": "<uuid>",
  "eventType": "order.created",
  "source": "order-api",
  "timestamp": "2026-03-25T12:00:00.000Z",
  "...payload": "..."
}
```

| Event                 | Topic              |
|-----------------------|--------------------|
| `order.created`       | `orders-topic`     |
| `inventory.reserved`  | `inventory-topic`  |
| `payment.completed`   | `payments-topic`   |

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop)

## Getting started

**1. Start all services**

```bash
docker compose up --build
```

All services wait for Kafka to be healthy before connecting (20 retries × 3 s backoff).

**2. Submit an order**

```bash
curl -X POST http://localhost:3000/orders \
  -H "Content-Type: application/json" \
  -d '{"orderId":"CMD-1001","customer":"Thierry","product":"Laptop","quantity":1,"amount":1200}'
```

**3. Check the order state**

```bash
curl http://localhost:3000/state
```

```json
{
  "orders": {
    "CMD-1001": {
      "status": "COMPLETED",
      "inventoryStatus": "RESERVED",
      "paymentStatus": "PAID",
      "notificationStatus": "SENT"
    }
  }
}
```

**4. Inspect the logs**

```bash
cat data/audit.log          # full event trail (all topics)
cat data/notifications.log  # notification records
```

## Kafka UI

Browse topics, messages, and consumer groups at [http://localhost:8080](http://localhost:8080).

## Project structure

```
kafka-event-demo/
├── docker-compose.yml
├── shared/
│   ├── constants.js   # topic names, event types, service/group names
│   ├── events.js      # createEvent() factory
│   ├── kafka.js       # KafkaJS client + connectWithRetry helper
│   └── state.js       # read/write data/state.json
├── order-api/
├── inventory-service/
├── payment-service/
├── notification-service/
├── audit-service/
└── data/              # runtime artefacts (gitignored): state.json, audit.log, notifications.log
```

## Infrastructure

| Component  | Internal address  | External port |
|------------|-------------------|---------------|
| Kafka      | `kafka:29092`     | `9092`        |
| Zookeeper  | `zookeeper:2181`  | `2181`        |
| Kafka UI   | —                 | `8080`        |
| order-api  | —                 | `3000`        |

Topics are auto-created by `order-api` on startup with 1 partition and replication factor 1.
