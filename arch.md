# HookFlow — MVP Architecture & Design

> Status: approved baseline (2026-12-29)
> Confirmed decisions: pragmatic layered architecture + Minimal APIs (no MediatR); ASP.NET Core Identity cookie + project API keys; PostgreSQL as system of record and retry scheduler, RabbitMQ for immediate work only, transactional outbox, no Redis in MVP.

## Research grounding

- **Standard Webhooks v1.0** (co-created by Svix): `webhook-id`, `webhook-timestamp`, `webhook-signature` headers; HMAC-SHA256 over `msg_id.timestamp.payload`; `whsec_` secrets; timestamp tolerance for replay protection; `webhook-id` as consumer idempotency key.
- **Svix retry schedule**: immediate, 5s, 5m, 30m, 2h, 5h, 10h, 10h; 2xx = success, 3xx = failure, `410 Gone` = disable endpoint, `Retry-After` honored, `webhook-delivery: abort-message` stops retries.
- **RabbitMQ TTL docs**: per-message TTL has head-of-line blocking (expired messages only dead-letter at queue head), so it is a poor fit for long, mixed-delay retries.

---

## 1. MVP requirements and user flows

| # | Capability | MVP interpretation |
|---|---|---|
| 1 | Register & create projects | Email/password registration (ASP.NET Core Identity), user owns one or more `Project` tenants |
| 2 | API keys | Project-scoped `hf_live_...` keys, SHA-256 hashed at rest, shown once, revocable |
| 3 | Register endpoints | HTTPS URL + description; unique `whsec_` signing secret returned once |
| 4 | Subscribe to event types | Project-defined event types (`user.created`), many-to-many with endpoints |
| 5 | Send events | Single `POST /events` with `Idempotency-Key`, payload <= 64 KB |
| 6 | Async delivery | Fan-out to matching active endpoints; queued via RabbitMQ; signed Standard Webhooks POST |
| 7 | Monitor delivery attempts | List messages, deliveries, and per-attempt status code / latency / error snippet |
| 8 | Retry failed deliveries | Manual retry of one failed `(message, endpoint)` delivery |
| 9 | Replay failed events | Re-fanout a historical message (or bounded date range) to current active endpoints |

**Explicitly out of MVP**: dashboard UI, secret rotation UI, asymmetric `v2a` signatures, multi-region, per-key scopes/RBAC, dead-letter email notifications, event schema registry, bulk ingest.

**Flow**

```mermaid
sequenceDiagram
    actor Dev as Developer
    participant API as HookFlow.Api
    participant DB as PostgreSQL
    participant RMQ as RabbitMQ
    participant W as HookFlow.Worker
    participant Cust as Customer Endpoint

    Dev->>API: POST /events (API key + Idempotency-Key)
    API->>DB: Message + Deliveries + Outbox (1 tx)
    API-->>Dev: 202 Accepted { msg_... }
    Note over API,DB: Outbox relay publishes {deliveryId}
    DB->>RMQ: delivery.immediate
    RMQ->>W: consume
    W->>DB: claim Delivery (FOR UPDATE / status guard)
    W->>Cust: POST signed (webhook-id, timestamp, signature)
    Cust-->>W: 2xx / non-2xx / timeout
    W->>DB: DeliveryAttempt + Delivery status/NextAttemptAt
    alt failed, attempts remaining
        Note over W,DB: Scheduler polls NextAttemptAt <= now
        DB->>RMQ: re-publish {deliveryId}
    else exhausted
        Note over W,DB: Delivery = Failed (visible in API)
    end
```

---

## 2. High-level architecture

**Deployables: two .NET 10 processes, one container image**

- `HookFlow.Api` — stateless ASP.NET Core Minimal APIs: account/control plane + ingest. Never makes outbound calls to customer URLs.
- `HookFlow.Worker` — hosts two `BackgroundService`s: RabbitMQ delivery consumer and Postgres retry scheduler. Isolated network egress (this is where SSRF risk lives).
- Same Docker image with a role argument (`--role api` / `--role worker`) keeps CI and ops simple.

**Solution layout**

```
HookFlow.slnx
src/HookFlow.Domain        # entities, enums, domain rules (signing payload, backoff, URL rules)
src/HookFlow.Infrastructure# EF Core DbContext, migrations, RabbitMQ, outbox relay, HTTP sender
src/HookFlow.Api           # Minimal API endpoints, auth, ProblemDetails, OpenAPI
src/HookFlow.Worker        # consumer + retry scheduler hosted services
tests/HookFlow.UnitTests
tests/HookFlow.IntegrationTests   # Testcontainers: Postgres + RabbitMQ
```

**Why not full Clean Architecture + MediatR CQRS?** The domain is ~80% CRUD plus one delivery state machine; handlers, mappers, and repository interfaces add ceremony without benefit. Keep a thin Domain -> Infrastructure -> Host dependency direction, use Minimal APIs with small application services, and introduce CQRS read models only if dashboard queries become a bottleneck.

**Infrastructure roles**

| Component | Role in MVP | Justification |
|---|---|---|
| PostgreSQL | System of record **and** retry scheduler | Already needed; single source of truth avoids divergence |
| RabbitMQ | Immediate work queue (`delivery.immediate`) + poison DLQ | Backpressure, parallel workers, publisher confirms |
| Redis | **Not used in MVP** | Rate limiting, hot counters, and dashboard caching can all start in Postgres / in-memory middleware; add only when multi-replica rate limiting or read load demands it |

**Key trade-off: retries live in Postgres, not RabbitMQ.** Per-message TTL + DLX queues cause head-of-line blocking and require one delay queue per delay bucket; the delayed-message plugin adds an operational dependency. Storing `NextAttemptAt` in `Delivery` with a partial index and polling via `FOR UPDATE SKIP LOCKED` handles delays from 5 seconds to 10 hours uniformly, is durable, and costs one indexed query every 1-2 seconds. RabbitMQ carries only "try now" messages. Revisit at very high scale with a tiered delay architecture.

---

## 3. Database entities and relationships

```mermaid
erDiagram
    User ||--o{ Project : owns
    Project ||--o{ ApiKey : has
    Project ||--o{ EventType : defines
    Project ||--o{ Endpoint : has
    Endpoint ||--o{ EndpointSubscription : subscribes
    EventType ||--o{ EndpointSubscription : subscribed_by
    Project ||--o{ Message : receives
    EventType ||--o{ Message : classifies
    Message ||--o{ Delivery : "fans out to"
    Endpoint ||--o{ Delivery : "target of"
    Delivery ||--o{ DeliveryAttempt : records
    Project ||--o{ OutboxMessage : queues

    User { uuid Id PK }
    Project { uuid Id PK, uuid OwnerId FK }
    ApiKey { uuid Id PK, uuid ProjectId FK, text KeyHash, text KeyPrefix }
    EventType { uuid Id PK, uuid ProjectId FK, text Name }
    Endpoint { uuid Id PK, uuid ProjectId FK, text Url, text SigningSecretEncrypted, text Status }
    EndpointSubscription { uuid EndpointId PK_FK, uuid EventTypeId PK_FK }
    Message { text Id PK, uuid ProjectId FK, uuid EventTypeId FK, text IdempotencyKey, text PayloadJson }
    Delivery { uuid Id PK, text MessageId FK, uuid EndpointId FK, text Status, timestamptz NextAttemptAt }
    DeliveryAttempt { uuid Id PK, uuid DeliveryId FK, int AttemptNumber, int ResponseStatusCode }
    OutboxMessage { uuid Id PK, uuid DeliveryId FK, bool PublishedAt }
```

**Design notes**

- `Message.Id` is `msg_` + 22-char Base62 ULID-like token — URL/header-safe and guaranteed to contain no `.` (required by Standard Webhooks signing). `Endpoint.Id` similarly `ep_...`.
- `Message.PayloadJson` stores the **exact canonical bytes** that were signed and sent. Never re-serialize per attempt; a whitespace change breaks signatures.
- Unique `(ProjectId, IdempotencyKey)` on `Message` gives producer-side ingest dedupe.
- Unique `(MessageId, EndpointId)` on `Delivery` gives one delivery job per fan-out target; retries mutate the same row, replays create new rows for targeted endpoints.
- `Delivery` carries the state machine: `Pending -> InProgress -> Succeeded | Scheduled | Failed | Aborted`, `AttemptNumber`, `NextAttemptAt`, `LeaseExpiresAt` (crash recovery), `LastError`.
- `DeliveryAttempt` is append-only: attempt number, start/end, duration, status code, error reason, response body truncated to ~1 KB.
- `OutboxMessage` solves the dual-write problem between committing `Message`/`Delivery` and publishing to RabbitMQ.
- Indexes: `Delivery (Status, NextAttemptAt)` partial where status in (`Pending`, `Scheduled`); `DeliveryAttempt (DeliveryId, AttemptNumber)`; `Message (ProjectId, CreatedAt DESC)`; `Delivery (EndpointId, Status)`.

---

## 4. API endpoint design

All responses use RFC 7807 `ProblemDetails`. All project-scoped endpoints require ownership check via Identity cookie **or** a project API key whose `ProjectId` matches the route `{projectId}`.

| Method & path | Auth | Purpose |
|---|---|---|
| `POST /api/v1/auth/register` | anonymous | Create user + default project + bootstrap API key (returned once) |
| `POST /api/v1/auth/login` | anonymous | Cookie session |
| `GET/POST /api/v1/projects` | cookie | List / create projects |
| `GET/POST /api/v1/projects/{projectId}/api-keys` | cookie/key | List / create keys; `DELETE .../{keyId}` revokes |
| `GET/POST /api/v1/projects/{projectId}/event-types` | cookie/key | Define event types (e.g. `user.created`) |
| `GET/POST /api/v1/projects/{projectId}/endpoints` | cookie/key | Register endpoint; response includes `signingSecret` **once** |
| `PATCH/DELETE /api/v1/projects/{projectId}/endpoints/{endpointId}` | cookie/key | Update URL/description, disable/delete |
| `PUT /api/v1/projects/{projectId}/endpoints/{endpointId}/subscriptions` | cookie/key | Replace subscribed event type list |
| `POST /api/v1/projects/{projectId}/events` | **API key** | Ingest event; `Idempotency-Key` header required |
| `GET /api/v1/projects/{projectId}/messages` | cookie/key | Paginated messages, filter by event type / date |
| `GET /api/v1/projects/{projectId}/messages/{messageId}/deliveries` | cookie/key | Per-endpoint delivery status |
| `GET /api/v1/projects/{projectId}/deliveries/{deliveryId}/attempts` | cookie/key | Attempt history with status codes and errors |
| `POST /api/v1/projects/{projectId}/deliveries/{deliveryId}/retry` | cookie/key | Retry a `Failed` delivery |
| `POST /api/v1/projects/{projectId}/messages/{messageId}/replay` | cookie/key | Re-fanout one message to active subscribed endpoints |
| `POST /api/v1/projects/{projectId}/replays` | cookie/key | Bounded bulk replay (`from`, `to`, `eventType`, max N) |

**Ingest request**

```http
POST /api/v1/projects/{projectId}/events
Authorization: Bearer hf_live_...
Idempotency-Key: order-paid-98231
Content-Type: application/json

{ "eventType": "order.paid", "data": { "orderId": "ord_123", "amount": 4200 } }
```

`202 Accepted` -> `{ "id": "msg_...", "eventType": "order.paid", "createdAt": "...", "deliveryCount": 2 }`. Re-sending the same `Idempotency-Key` returns the same `id` without creating new deliveries. Invalid JSON, unknown event type, or > 64 KB -> `400`/`422`; over rate limit -> `429`.

**Retry vs replay (important semantic distinction)**

- **Retry** re-enqueues an *existing* `Delivery` row (same `webhook-id`) after failure; attempt counter continues from the schedule.
- **Replay** creates *new* `Delivery` rows for a historical `Message` against currently active endpoints — useful after an endpoint outage or when a new endpoint is added. Keeps the original `webhook-id` so consumer idempotency still protects them.

---

## 5. Event delivery lifecycle

1. **Ingest & fan-out**: validate key, idempotency, event type, size. In one DB transaction insert `Message`, one `Delivery` per active subscribed endpoint, and `OutboxMessage` rows. Return `202`.
2. **Outbox relay**: background service publishes `{ deliveryId }` to `delivery.immediate` with publisher confirms, then marks outbox rows published. Payload never goes on the broker — the worker loads it from Postgres, so state and payload cannot diverge.
3. **Claim**: worker loads `Delivery`, `Message`, `Endpoint`; atomically claims via `UPDATE ... WHERE Id = @id AND Status = 'Pending' AND LeaseExpiresAt IS NULL`. Duplicate deliveries are no-ops.
4. **SSRF check + sign + send**:
   - Resolve endpoint hostname, reject private/loopback/link-local/metadata IPs, and pin the validated IP for the connection (defeats DNS rebinding).
   - Compute `webhook-timestamp` = current Unix seconds (fresh per attempt), sign exact stored `PayloadJson` with `HMAC-SHA256(secret, "msg_id.timestamp.payload")`.
   - Headers: `webhook-id`, `webhook-timestamp`, `webhook-signature: v1,<base64>`, `Content-Type: application/json`, `User-Agent`.
   - `HttpClient` with 20s timeout, `AllowAutoRedirect = false`, response body read capped at 2 KB.
5. **Classify outcome**:
   - `2xx` -> `Succeeded`.
   - `410 Gone` -> disable endpoint, `Aborted`.
   - Response header `webhook-delivery: abort-message` -> `Failed`, stop retrying.
   - `429`/`503` with `Retry-After` -> honor delay (clamped to schedule bounds).
   - Anything else / timeout / connection error -> record `DeliveryAttempt`, increment `AttemptNumber`, compute next delay with +-10% jitter.
6. **Retry schedule** (adapted from Standard Webhooks / Svix, 8 attempts): `0s, 5s, 5m, 30m, 2h, 5h, 10h, 10h`. On exhaustion -> `Failed`, visible in monitoring API.
7. **Recovery**: worker sets `LeaseExpiresAt = now + 60s` when claiming; scheduler reclaims stale `InProgress` rows after a crash. At-least-once is unavoidable, which is why `webhook-id` is stable and consumers deduplicate.

---

## 6. Reliability and failure-handling strategy

| Failure mode | Mitigation |
|---|---|
| DB commit succeeds, RabbitMQ publish fails | Transactional outbox + relay |
| Duplicate broker message / worker retry after crash | Idempotent claim + unique `(MessageId, EndpointId)`; stable `webhook-id` for consumer dedupe |
| Worker dies mid-HTTP call | `LeaseExpiresAt` reclaim; possible duplicate delivery accepted by at-least-once contract |
| Persistent failing endpoint | Exponential backoff with jitter, max attempts, chronic-failure auto-disable (Milestone 5) |
| Poison message / unhandled exception | `basic.nack(requeue: false)` -> `delivery.poison` DLQ + metric/alert |
| Slow or malicious receiver | 20s timeout, capped response read, per-endpoint concurrency cap (bulkhead), no redirects |
| Retry storm on replay | Bounded replay API, per-project rate limit, backoff + jitter |
| Broker down | API still accepts events (outbox accumulates); scheduler and relay recover automatically |

**Observability (Prometheus + Grafana)**

Built-in .NET `System.Diagnostics.Metrics` / OpenTelemetry plus RabbitMQ exporter. Key metrics: `hookflow_messages_received_total`, `hookflow_deliveries_total{status}`, `hookflow_delivery_attempts_total{result,status_code}`, `hookflow_delivery_duration_seconds`, `hookflow_outbox_pending`, `hookflow_delivery_queue_depth`, `hookflow_ssrf_blocked_total`. Dashboards: ingest rate, delivery success rate, p95 attempt latency, retry backlog, failures by status code, DLQ depth.

**Testing (xUnit)**

- Unit: Standard Webhooks signing/verification vectors, backoff + jitter, SSRF IP classification, canonical payload handling.
- Integration (Testcontainers): full ingest -> outbox -> worker -> 2xx / 500 / timeout -> retry -> exhausted; idempotency; replay; cross-project authorization isolation.

---

## 7. Security risks (highest first)

1. **SSRF — the #1 risk in any webhook platform.** A user-supplied URL can hit cloud metadata (`169.254.169.254`), localhost, or internal services from the worker's network. Mitigations: HTTPS-only in production, DNS resolution + private/loopback/link-local/IPv6-ULA rejection on *every* attempt, pin the resolved IP in `SocketsHttpHandler.ConnectCallback`, disable redirects, and put workers in a dedicated egress-restricted subnet/proxy (e.g. Smokescreen) as defense in depth. Validating at endpoint creation alone is insufficient (DNS rebinding).
2. **API key leakage / IDOR.** Store only SHA-256 hash + display prefix; constant-time verification; bind `ProjectId` to the key and verify against route parameter on every request; no secrets in logs; support rotation and revocation.
3. **Signing secret compromise.** One unique 32-byte `whsec_` per endpoint, encrypt at rest (ASP.NET Data Protection with persisted key ring / KMS), display once, provide rotation with dual signatures in `webhook-signature` for zero downtime.
4. **Replay & spoofing of outbound webhooks.** Timestamp tolerance (e.g. +-5 min), HMAC over `id.timestamp.body`, exact raw body signing, consumer idempotency via `webhook-id`.
5. **Resource abuse.** Payload size cap (64 KB), rate limiting on ingest, per-endpoint concurrency caps, bounded bulk replay, response body cap, queue length limits.
6. **Log/data hygiene.** Never log payloads, API keys, or signing secrets; truncate and sanitize response snippets; structured logs keyed by `DeliveryId`/`CorrelationId`.

---

## 8. Suggested milestones

| M | Goal | Deliverable / learning focus |
|---|---|---|
| **M0** | Bootstrap | Solution, .NET 10, EF Core migrations, Docker Compose (Postgres, RabbitMQ, Prometheus, Grafana), GitHub Actions build/test, health checks |
| **M1** | Control plane | Identity, projects, API keys, event types, endpoints + secrets, subscriptions; IDOR tests |
| **M2** | Ingest | `POST /events`, idempotency, fan-out transaction, outbox table + relay; dual-write problem |
| **M3** | Delivery worker | RabbitMQ consumer, Standard Webhooks signing, HTTP sender, SSRF guard, attempt recording, Postgres retry scheduler; at-least-once semantics |
| **M4** | Operations | Monitoring endpoints, manual retry, replay, Prometheus metrics + Grafana dashboard, DLQ handling |
| **M5** | Hardening | Secret rotation, rate limiting, `Retry-After`/`abort-message`, chronic-failure auto-disable, load test (k6), quickstart docs |
| **M6** | Optional stretch | Redis only if justified (distributed rate limiting / caching), asymmetric `v2a` signing, partitioning `DeliveryAttempt` |

Each milestone ends with a runnable `docker compose up` and automated tests — no big-bang integration.
