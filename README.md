# Tomato Live

Order dispatch and live-tracking backend built with **Java 17, Spring Boot 3.3.5, PostgreSQL 16, Redis 7 GEO, RabbitMQ 3, JWT auth, and Server-Sent Events (SSE)**.

See [ARCHITECTURE.md](ARCHITECTURE.md) for system diagrams, data model, and engineering trade-offs.

## Local Setup

Requirements: Docker Desktop with Compose.

1. Copy `.env.example` to `.env` if running outside Docker Compose (Docker Compose sets local defaults automatically).
2. Start the full stack:

```bash
docker compose up -d --build
```

Services:
- **API:** `http://localhost:8080`
- **OpenAPI / Swagger UI:** `http://localhost:8080/docs` (spec JSON: `/v3/api-docs`)
- **RabbitMQ Management:** `http://localhost:15672` (`guest` / `guest`)
- **PostgreSQL:** `localhost:5432` (`tomato` / `tomato`)
- **Redis:** `localhost:6379`

RabbitMQ has a healthcheck in `docker-compose.yml`, so the `app` container waits until Postgres and RabbitMQ are healthy before connecting.

## Test Logins / Creating Actors

No hardcoded user passwords are needed. When `EVAL_ENABLED=true`, generate fresh actors and signed JWTs via:

```bash
curl -X POST http://localhost:8080/api/eval/actors \
  -H "Content-Type: application/json" \
  -d '{"riders":3,"restaurants":1,"customers":1,"near":{"lat":12.9716,"lng":77.5946},"rider_capacity":2}'
```

Returns `riders` (`id`, `token`, `capacity`), `restaurants` (`id`, `token`), and `customers` (`id`, `token`). Pass `Authorization: Bearer <token>` on protected endpoints.

## Environment Variables

See [`.env.example`](.env.example). Key variables:
- `EVAL_ENABLED`: enables `/api/eval/actors` (`true` for evaluation deployment)
- `WEBHOOK_SECRET`: HMAC-SHA256 secret for `/api/payments/webhook` (`whsec_aiopen_r2_test` for evaluation)
- `JWT_SECRET`: 32+ character HMAC signing key for JWTs
- `DISPATCH_RADIUS_KM`: nearest-rider search radius (default `8`)

## API Endpoints

| Method | Path | Auth / Role | Notes |
|---|---|---|---|
| `POST` | `/api/eval/actors` | Public (flag-gated) | Creates test actors and JWTs |
| `POST` | `/api/orders` | `customer` | Requires `Idempotency-Key` header |
| `GET` | `/api/orders/:id` | Owner, restaurant, assigned rider, `admin` | Returns `id`, `status`, `total`, `paid`, `rider_id` |
| `POST` | `/api/orders/:id/status` | `restaurant`, `rider`, `customer` | Enforces legal state transitions and cancellation |
| `POST` | `/api/riders/:id/location` | `rider` (self) | Writes Redis GEO + heartbeat; pushes live ETA via SSE |
| `GET` | `/api/riders/:id/offers` | `rider` (self), `admin` | Lists active `PENDING` offers |
| `POST` | `/api/riders/:id/offers/:offerId/accept` | `rider` (self) | Locks offer + rider, checks expiry & capacity, assigns atomically |
| `POST` | `/api/payments/webhook` | `X-Signature` HMAC | Verifies `t=<unix>,v1=<hex>` (5-min window) & deduplicates event ID |
| `GET` | `/api/orders/:id/track` | Owner, `admin` | SSE stream (`snapshot` and `order-update` events with `eta_minutes`) |
| `POST` | `/api/support/ask` | Owner, `admin` | Returns grounded status, answer, and delay reason from PostgreSQL |

## Feature Status

| Requirement | Status | Notes |
|---|---|---|
| M1: Auth & roles (JWT, validation, uniform error format) | Implemented | `customer`, `restaurant`, `rider`, `admin` |
| M2: Order state machine & idempotency | Implemented | Advisory lock + `idempotency` table; atomic `WHERE status=?` updates; `CANCELLED` supported |
| M3: Rider locations & offline detection | Implemented | Redis GEO + 60s heartbeat sweep |
| M4: Async dispatch, 30s expiry, race-safe assignment | Implemented | RabbitMQ worker, ascending GEO search, `FOR UPDATE` locks, capacity check |
| M5: Live tracking & ETA (SSE) | Implemented | Distance-based Haversine ETA; emitter cleanup on completion/timeout/error |
| M6: Signed payment webhook & replay protection | Implemented | Constant-time HMAC-SHA256 verification, 300s tolerance, `webhook_events` deduplication |
| M7: Grounded AI support | Implemented | Deterministic DB-backed answers; no invented statuses (no external LLM wired yet) |
| G1: Integration tests (Testcontainers) | Pending | End-to-end API flows verified via PowerShell script |
| G2: Simulator (200 orders / 100 riders) | Implemented | `python scripts/simulate.py` — 200/200 assigned across 100/100 riders in 42.0s, 0 double assignments, 0 over-capacity, 5x concurrent accept race: 1 win / 4 rejected |
| Bonus: Batching / surge pricing / rate limiting | Not started | Planned next |

## Payment Webhook Signing Example (Python)

Sign the exact raw body without reformatting it:

```python
import time, hmac, hashlib, requests

secret = b"whsec_aiopen_r2_test"
body = '{"id":"evt_001","type":"payment.succeeded","data":{"order_id":"ORDER_UUID","amount":499.00}}'
t = str(int(time.time()))
sig = hmac.new(secret, f"{t}.{body}".encode(), hashlib.sha256).hexdigest()

r = requests.post(
    "http://localhost:8080/api/payments/webhook",
    data=body,
    headers={"Content-Type": "application/json", "X-Signature": f"t={t},v1={sig}"},
)
print(r.status_code, r.text)
```

## AI Usage Log

- **Project scaffolding:** Generated initial Spring Boot, `schema.sql`, `Dockerfile`, and `docker-compose.yml` baseline with ChatGPT.
- **Debugging & hardening (Antigravity / Gemini):**
  - Fixed Spring CGLIB proxy bug where `ApiController` read `@Value` field `s.evalEnabled` directly (`isEvalEnabled()` getter).
  - Fixed `dispatch()` crash on offline riders (`queryForObject` throwing `EmptyResultDataAccessException`), added ascending GEO sorting (`sortAscending()`), and null-checked GEO results.
  - Replaced hardcoded `8`-minute ETA with Haversine distance-based ETA in `location()` and `track()`.
  - Fixed `support()` to report assigned riders while order status is `READY`, allowed `admin` on `GET /api/riders/:id/offers`, guarded `paymentWebhook()` SSE emit with `updated == 1`, added `CANCELLED` rules and atomic `AND status=?` updates in `status()`, and added SSE timeout/error cleanup.
  - Added RabbitMQ healthcheck to `docker-compose.yml` to eliminate startup race conditions.
  - Verified all flows end-to-end locally with PowerShell scripts (actors, idempotency, webhook timestamp/signature/replay, illegal transitions, cancellation, nearest-rider selection, support answers, and dynamic SSE ETA).
  - Refactored single-file app into clean packages (config, security, dto, controller, service, worker).
  - Added ctive + pendingForRider >= cap check in TomatoService.dispatch() to prevent overloading riders with pending offers (improved 100-rider / 200-order simulation from 185/200 in 71s to 200/200 in 42s).
  - Added scripts/simulate.py concurrency load simulator.
  - Drafted .env.example, ARCHITECTURE.md, and updated README.md to match the codebase.