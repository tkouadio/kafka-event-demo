# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Overview

This is a proof-of-concept event-driven microservices architecture using Apache Kafka as the central event bus. It simulates an e-commerce order workflow where services communicate exclusively through Kafka events. All services are Node.js (CommonJS) using KafkaJS and Express.

## Commands

### Start the full system
```bash
docker compose up --build
```

### Trigger an order (manual stimulus)
```bash
curl -X POST http://localhost:3000/orders \
  -H "Content-Type: application/json" \
  -d '{"orderId":"CMD-1001","customer":"Thierry","product":"Laptop","quantity":1,"amount":1200}'
```

### Inspect results
```bash
curl http://localhost:3000/state     # Current order state (JSON)
cat data/audit.log                   # Full event trail
cat data/notifications.log           # Sent notifications
```

### Kafka UI
```
http://localhost:8080
```

## Architecture

### Event flow (linear chain + parallel audit)
```
POST /orders
  → order-api       publishes order.created      → orders-topic
  → inventory-service publishes inventory.reserved → inventory-topic
  → payment-service  publishes payment.completed  → payments-topic
  → notification-service (terminal: writes notifications.log, marks COMPLETED)
  → audit-service (parallel: consumes all 3 topics, writes audit.log)
```

### Services and their Kafka roles

| Service | Consumes | Produces |
|---|---|---|
| order-api | — | `orders-topic` |
| inventory-service | `orders-topic` | `inventory-topic` |
| payment-service | `inventory-topic` | `payments-topic` |
| notification-service | `payments-topic` | — |
| audit-service | all 3 topics | — |

### Shared state
All services share a Docker volume mounted at `/app/data`. State is persisted in `data/state.json` (read/written by order-api and other services). This file and the log files are gitignored.

### Common service patterns
- Kafka connection retry: 20 attempts × 3s backoff
- Event format: `{ eventId (UUID), eventType, source, timestamp, ...payload }`
- No inter-service HTTP calls — all coordination is through Kafka topics

### Infrastructure
- Kafka broker: internal `kafka:29092`, external `localhost:9092`
- Zookeeper: port 2181
- Topics auto-created with 1 partition, replication factor 1
