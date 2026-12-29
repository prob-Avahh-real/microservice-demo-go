# microservice-demo-go

[![CI](https://github.com/prob-Avahh-real/microservice-demo-go/actions/workflows/ci.yml/badge.svg)](https://github.com/prob-Avahh-real/microservice-demo-go/actions/workflows/ci.yml)

Zero-dependency 5-service Go rewrite of the Java 21 / Spring Cloud reference [prob-Avahh-real/microservice-demo-java](https://github.com/prob-Avahh-real/microservice-demo-java).

This repository keeps the same ports, HTTP contracts, saga states, chaos switches, and failure semantics, and implements them with idiomatic Go 1.23+: `context.Context` cancellation, `log/slog` JSON logs, graceful shutdown, Prometheus metrics, and race-tested concurrency.

No Docker, database, Redis, Kafka, or service mesh is required. All five processes run locally and in CI.

## Architecture

```mermaid
flowchart LR
  Client["curl / client"] --> GW["api-gateway :8080"]
  GW -->|"lb://order-service"| ORD["order-service :8081"]
  GW -->|"lb://inventory-service"| INV["inventory-service :8082"]
  ORD -->|"deduct / lookup / restore"| INV
  GW -.-> DISC["discovery-server :8761"]
  ORD -.-> DISC
  INV -.-> DISC
  ORD -.-> CFG["config-server :8888"]
  INV -.-> CFG
  GW -.-> CFG
```

| Service | Port | Role |
|---------|------|------|
| `config-server` | 8888 | Central config documents plus runtime overlay endpoints |
| `discovery-server` | 8761 | Register, heartbeat, TTL eviction, instance lookup |
| `api-gateway` | 8080 | Discovery routing, round-robin, CORS, `X-Trace-Id` |
| `order-service` | 8081 | Idempotent orders, orchestrated saga, circuit breaker, recovery |
| `inventory-service` | 8082 | Concurrent stock ledger, compensation, chaos injection |

Call chain: `/api/orders/**` → strip `/api` → `order-service` → discovery lookup → `inventory-service`.

## Quickstart

Requires Go 1.23+.

```bash
gofmt -l .
go vet ./...
go test -race ./...
go build ./...
go test -tags=e2e -timeout 10m -v ./e2e
```

Start the cluster:

```bash
bash scripts/run-all.sh
bash scripts/e2e.sh
bash scripts/stop-all.sh
```

Place an order through the gateway:

```bash
curl -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-order-001' \
  -H 'X-Trace-Id: demo-trace-001' \
  -d '{"sku":"MONITOR","quantity":3}'
```

## API and resilience

Responses use `{ok, code, message, data}`.

| Method | Path via gateway | Notes |
|--------|------------------|-------|
| GET | `/api/inventory/{sku}` | Stock snapshot |
| POST | `/api/inventory/deduct` | Idempotent `deductionId` ledger |
| POST | `/api/inventory/restore` | Compensation; repeat restore is a no-op |
| GET | `/api/inventory/deductions/{id}` | Saga reconciliation lookup |
| POST | `/api/orders` | Optional `Idempotency-Key` |
| POST | `/api/orders/chaos?failAfterDeduct=true` | Force compensation |
| POST | `/api/inventory/chaos?enabled=true` | 503 before deduct, opens the breaker |

Direct service ports also expose `/healthz`, `/readyz`, `/metrics`, and `/diagnostics/config`.

### Order result contract

| status | Meaning | HTTP |
|--------|---------|------|
| `CREATED` | Stock deducted and order completed, including forward recovery after timeout | 200 |
| `REJECTED` | Business rejection; upstream was healthy | 200 |
| `DEGRADED` | Technical failure and ledger lookup confirmed stock was **not** deducted | 200 |
| `PENDING` | Technical failure and lookup also failed; outcome unknown | 200 |
| `COMPENSATED` | Stock had been deducted; compensation restored it | 200 |

- `quantity <= 0` → HTTP 400 `INVALID_REQUEST`
- quantity above the config-server limit (20) → HTTP 200 `REJECTED`
- same `Idempotency-Key` with a different `sku:quantity` → HTTP 409 `IDEMPOTENCY_CONFLICT`
- `remaining = -1` means unknown; it is never rewritten as `0`

Saga flow: persist `PENDING` → deduct with `deductionId=orderNo` → `CREATED` / `REJECTED` / reconcile → `DEGRADED` or forward `CREATED` / compensate `COMPENSATED`. Interrupted `PENDING` and `COMPENSATING` orders are retried by an in-process recovery loop.

Business rejections do not count as circuit-breaker failures. Chaos 503s and timeouts do. Local breaker fallback needs 100 calls before it can open; config-server lowers that to 3 so an open breaker is also proof that remote config was applied.

## Verified locally

These commands were run on this change:

- `gofmt -l .` → clean
- `go vet ./...` → exit 0
- `go build ./...` → exit 0
- `go test -race ./...` → 25 unit/stress tests PASS
- `go test -tags=e2e -timeout 10m -v ./e2e` → 11/11 E2E assertions PASS

The E2E suite starts all five processes and checks happy-path deduction, idempotent replay and 409 mismatch, concurrent oversell protection, saga compensation, interrupted-saga recovery, timeout forward recovery, chaos plus circuit-breaker fallback, `X-Trace-Id` propagation, Prometheus `/metrics`, and discovery registration.

## Limits

Guarantees last only while the processes live. State is in-memory: a restart drops orders, stock, ledger rows, and idempotency keys. Chaos and `_reset` endpoints are unauthenticated and intended for local demo use.

Original Java 21 / Spring Cloud version: [prob-Avahh-real/microservice-demo-java](https://github.com/prob-Avahh-real/microservice-demo-java).
