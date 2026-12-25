# Tomato Live — Architecture

## Overview

Tomato Live is a **modular monolith** built with Java 17 and Spring Boot 3.3.5. It separates synchronous order/auth APIs from asynchronous dispatch using RabbitMQ, keeps high-frequency rider locations in Redis GEO, uses PostgreSQL as the concurrency-safe source of truth, and streams live updates to customers over Server-Sent Events (SSE).

## System Diagram

```mermaid
flowchart LR
    C[Customer] -->|POST /api/orders Idempotency-Key| API[Spring Boot API]
    P[Payment Provider] -->|POST /api/payments/webhook HMAC| API
    R[Restaurant] -->|POST /api/orders/:id/status READY| API
    D[Rider] -->|POST /api/riders/:id/location every 5s| API
    D -->|POST /api/riders/:id/offers/:offerId/accept| API
    C -->|GET /api/orders/:id/track SSE| API
    C -->|POST /api/support/ask| API

    API --> PG[(PostgreSQL Source of Truth)]
    API --> RD[(Redis GEO riders:geo)]
    API -->|publish orderId| MQ[[RabbitMQ tomato.dispatch]]
    MQ --> W[DispatchWorker]
    W -->|nearest active riders| RD
    W -->|create 30s offer| PG
    SCH[Scheduled Sweep every 5s] -->|expire offers & requeue| PG
    SCH -->|republish| MQ
```

## Dispatch & Concurrency Flow

```mermaid
sequenceDiagram
    participant R as Restaurant
    participant API as Spring Boot API
    participant PG as PostgreSQL
    participant MQ as RabbitMQ
    participant W as DispatchWorker
    participant RD as Redis GEO
    participant D as Rider

    R->>API: POST /api/orders/:id/status (READY)
    API->>PG: UPDATE orders SET status='READY' WHERE id=? AND status='ACCEPTED'
    API->>MQ: publish orderId (routing key: dispatch)
    MQ->>W: consume orderId
    W->>PG: SELECT orders ... FOR UPDATE (guard paid, READY, unassigned, no pending offer)
    W->>RD: GEORADIUS riders:geo ASC (within dispatch-radius-km)
    W->>PG: pick nearest online rider below capacity not yet offered
    W->>PG: INSERT offers (status='PENDING', expires_at=now()+30s)
    D->>API: POST /api/riders/:id/offers/:offerId/accept
    API->>PG: expire overdue offers, lock offer FOR UPDATE, lock rider actor FOR UPDATE
    API->>PG: check active < capacity
    API->>PG: UPDATE orders SET rider_id=? WHERE id=? AND rider_id IS NULL AND status='READY'
    API->>PG: mark offer ACCEPTED, cancel other PENDING offers
```

## Data Model

### PostgreSQL (`src/main/resources/schema.sql`)

| Table | Columns | Purpose / Key Constraints |
|---|---|---|
| `actors` | `id`, `role`, `token_name`, `capacity`, `active`, `lat`, `lng`, `last_seen`, `created_at` | Customers, restaurants, riders, admins; `idx_actors_rider(role, active, last_seen)` supports offline detection |
| `orders` | `id`, `customer_id`, `restaurant_id`, `status`, `total`, `delivery_lat`, `delivery_lng`, `rider_id`, `created_at`, `updated_at`, `paid`, `delay_reason` | Order state machine & assignment; `CHECK (total > 0)`, `idx_orders_status(status)` |
| `idempotency` | `key` (PK), `order_id` | Duplicate `POST /api/orders` calls with the same `Idempotency-Key` return the original order |
| `offers` | `id`, `order_id`, `rider_id`, `status`, `expires_at`, `created_at` | 30s dispatch offers; `UNIQUE (order_id, rider_id)`, `idx_offers_rider_status(rider_id, status)` |
| `webhook_events` | `id` (PK), `received_at` | Replay-safe deduplication for payment webhooks |

### Redis & RabbitMQ

| Component | Key / Resource | Purpose |
|---|---|---|
| Redis GEO | `riders:geo` | High-frequency rider coordinate writes and ascending nearest-rider queries (`dispatch-radius-km`, default `8 km`) |
| Redis String | `rider:loc:<riderId>` (TTL `75s`) | Latest cached coordinates per rider |
| RabbitMQ Exchange | `tomato.exchange` (direct) | Receives order IDs when marked `READY` or when an offer expires |
| RabbitMQ Queue | `tomato.dispatch` (durable, key `dispatch`) | Consumed asynchronously by `DispatchWorker` |

## Order State Machine

- `PLACED` -> `ACCEPTED` *(only via verified `payment.succeeded` webhook)*
- `ACCEPTED` -> `READY` *(restaurant only; enqueues async dispatch)*
- `READY` -> `PICKED_UP` -> `DELIVERED` *(assigned rider only)*
- `PLACED` / `ACCEPTED` -> `CANCELLED` *(customer or restaurant)*

All status transitions use an atomic conditional update: `UPDATE orders SET status=?, delay_reason=?, updated_at=now() WHERE id=? AND status=?`.

## Key Design Decisions & Trade-Offs

| Decision | Benefit | Trade-Off / Next Step |
|---|---|---|
| PostgreSQL row locks + conditional `UPDATE` | Zero double assignments and strict capacity enforcement under concurrency | Single primary DB write path; add partitioning/read replicas at higher scale |
| Redis GEO for discovery, Postgres for truth | Fast 5s location writes and nearest-rider sorting with ACID assignment | Riders silent >60s are filtered in Postgres and marked inactive by the 5s sweep |
| Modular monolith + RabbitMQ | Simple single deployment with async dispatch off the HTTP thread | Add transactional outbox and dead-letter queue for guaranteed delivery across crashes |
| In-memory SSE registry (`ConcurrentHashMap`) | Zero extra infra for single-instance real-time tracking with cleanup | Single-instance only; back with Redis Pub/Sub before horizontal scaling |
| Haversine ETA (20 km/h city estimate) | Lightweight real-time ETA that updates as the rider moves | Not traffic/road-network aware; swap in OSRM / Google Routes API later |
| Deterministic DB-backed support answers | Zero hallucinated order statuses or delays | Template-based phrasing; wrap an LLM around the same read-only order tool later |