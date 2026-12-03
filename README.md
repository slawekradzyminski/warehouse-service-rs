# warehouse-service-rs

The warehouse service of the Awesome Testing stack: shipments and parcels across warehouse
locations, carrier tracking, returns (RMA), suppliers and purchase orders, and the stock
ledger the backend reserves against at checkout. Rust (axum, sqlx, tokio) on PostgreSQL.

This file is the service's contract: what other parts of the stack observe. Change it together
with the code, and cover every behaviour it describes with a test.

## 1. Consumers

| Consumer | What it uses |
| --- | --- |
| Frontend, through the gateway (`/api/v1/...`) | Warehouse, shipment, tracking, returns and purchasing endpoints with the backend's RS256 JWT |
| Backend (`WAREHOUSE_URL`) | `/internal/v1/stock/**` with `Authorization: Bearer <BACKEND_SERVICE_TOKEN>` |
| Backend (called by this service) | `/internal/v1/**` with `X-Service-Token: <WAREHOUSE_SERVICE_TOKEN>`, `X-Request-Id`, `traceparent` |
| Artemis (`broker` transport) | Queue `<address>::<address>.warehouse-service`, redelivery and dead-lettering |
| Compose healthchecks | `bash -ec 'exec 3<>/dev/tcp/127.0.0.1/4003 ...'` against `/actuator/health` or `/actuator/health/readiness` |
| Metrics scrapers | `/actuator/prometheus` (no stack profile runs a scraper today) |
| Jaeger (tracing overlay) | OTLP HTTP spans, service `warehouse-service` |
| Course compatibility check, e2e suites | Public API through the gateway |

## 2. HTTP API

Port 4003. Every response carries `X-Request-Id` (see section 7).

### Security chains

1. `/internal/v1/stock/**`: only the backend's service token. Without a configured
   `BACKEND_SERVICE_TOKEN` every call answers 404 `{"message":"Not found"}`; a missing or wrong
   `Authorization: Bearer` answers 401 `{"message":"Invalid service token"}`. Tokens are
   compared as SHA-256 digests in constant time. The JWT chain is not involved.
2. Everything else: `Authorization: Bearer <jwt>`.
   - Public (no token): `/v3/api-docs`, `/v3/api-docs/**`, `/v3/api-docs.yaml`,
     `/actuator/health`, `/actuator/health/**`, `/actuator/prometheus`,
     `GET /api/v1/tracking/*`.
   - Anything else without a token: 401 `{"message":"Unauthorized"}`, also for unknown paths.
   - A present but invalid token: 401 `{"message":"Invalid or expired token"}` immediately,
     also on public paths. JWKS fetch failure while the key is not cached: 503
     `{"message":"Backend unavailable"}`.
   - Wrong role: 403 `{"message":"Access denied"}`. Role checks run after the request body was
     read and validated, so a malformed body from a client without the role is 400, not 403.
   - Filter-written 401/403 bodies use `Content-Type: application/json;charset=UTF-8`.

JWT rules: RS256 only (`alg` must be `RS256`, so HMAC key-confusion tokens are rejected), `kid`
required, keys from `GET {backend}/internal/v1/jwks.json` cached by `kid`; an unknown `kid`
refetches at most once per `JWT_JWKS_REFRESH_INTERVAL` (default 10 s), concurrent requests wait
for the one fetch in flight. `exp` is required and `nbf` checked when present, without leeway
(the backend always sets `exp`; a token without one would never expire). `sub` must be
non-blank. Roles come from the `auth` claim (`[{"authority":"ROLE_X"}]` or plain strings); only
`ROLE_*` entries count and at least one is required.

### Endpoints

| Method and path | Access | Success | Notable errors |
| --- | --- | --- | --- |
| `GET /api/v1/warehouse/queue?page&size` | WAREHOUSE, ADMIN | 200 page of `OrderDto` (backend `PAID` + fulfilment `NONE`) | 503 |
| `POST /api/v1/warehouse/shipments` `{orderId}` | WAREHOUSE, ADMIN | 201 first parcel | 400 `{"orderId":"Order ID is required"}`, 404, 409 (`Only PAID orders can be released to the warehouse`, `Order already has a shipment`, `No active warehouse location stocks <category>`, `No active warehouse location`) |
| `GET /api/v1/warehouse/shipments?status&page&size` | WAREHOUSE, ADMIN | 200 page, oldest first (`createdAt`, `id`) | 400 invalid status |
| `GET /api/v1/warehouse/shipments/{id}` | WAREHOUSE, ADMIN | 200 | 404 `Shipment not found` |
| `GET /api/v1/warehouse/shipments/{id}/pick-list` | WAREHOUSE, ADMIN | 200 `PickListDto` | 404, 503 |
| `POST .../{id}/pick` | WAREHOUSE, ADMIN | 200 | 409 `Cannot pick a shipment in status X`, 409 `Order was cancelled by the customer` |
| `POST .../{id}/pack` `{weightKg}` | WAREHOUSE, ADMIN | 200 | 400 weight 0.01-30.00, at most 2 decimals |
| `POST .../{id}/ship` `{carrier, trackingNumber?}` | WAREHOUSE, ADMIN | 200 | 400 `Tracking number for DHL must be 10 digits`, 400 blank tracking number |
| `POST .../{id}/deliver` | WAREHOUSE, ADMIN | 200 | 409 |
| `POST .../{id}/carrier/advance` | WAREHOUSE, ADMIN | 200 `TrackingDto` | 409 `Only simulated SHIPPED shipments can be advanced` |
| `POST .../{id}/cancel` | WAREHOUSE, ADMIN | 200 | 409 `Cannot cancel order N: its parcel from GDN is already PACKED` |
| `POST .../{id}/reallocate` `{targetLocation?}` (body optional) | WAREHOUSE, ADMIN | 200 | 400 code pattern, 404, 409 (six reasons) |
| `POST .../{id}/short-pick` `{productId, missingQuantity}` | WAREHOUSE, ADMIN | 200 | 400, 404 `Product is not in this shipment`, 409 |
| `GET /api/v1/warehouse/locations` | WAREHOUSE, ADMIN | 200 list by priority, code | |
| `PUT /api/v1/warehouse/locations/{code}` `{active}` | WAREHOUSE, ADMIN | 200 | 400 `{"active":"active is required"}`, 404 `Warehouse location not found` |
| `GET /api/v1/warehouse/reconciliation` | WAREHOUSE, ADMIN | 200 list | 503 |
| `GET /api/v1/orders/{id}/shipment` | owner, ADMIN | 200 first parcel | 404 `Order not found` / `Shipment not found` |
| `GET /api/v1/orders/{id}/shipments` | owner, ADMIN | 200 list (`[]` before release) | 404 `Order not found` |
| `GET /api/v1/orders/{id}/shipment/tracking` | owner, ADMIN | 200 `TrackingDto` | 404 |
| `GET /api/v1/tracking/{trackingNumber}` | public | 200 `PublicTrackingDto` | 404 `Tracking number not found` |
| `POST /api/v1/orders/{orderId}/returns` | authenticated | 201 `ReturnDto` | 400, 404, 409 |
| `GET /api/v1/returns?page&size` (size default 10) | authenticated | 200 page newest first | |
| `GET /api/v1/returns/{id}` | authenticated, own | 200 | 404 `Return not found` |
| `GET /api/v1/admin/returns?status&page&size` | ADMIN | 200 page oldest first | |
| `GET /api/v1/admin/returns/{id}` | ADMIN | 200 | 404 |
| `POST /api/v1/admin/returns/{id}/approve`, `/reject` `{note}`, `/receive` `{items}`, `/refund` | ADMIN | 200 | 400, 404, 409 `Cannot approve a return in status X` |
| `GET /api/v1/admin/suppliers` | ADMIN | 200 by name | |
| `POST /api/v1/admin/suppliers` | ADMIN | 201 | 400, 409 `Supplier name already exists` |
| `GET /api/v1/admin/purchase-orders?status&page&size` | ADMIN | 200 page, id desc | |
| `GET/PUT /api/v1/admin/purchase-orders/{id}` | ADMIN | 200 | 404 `Purchase order not found`, 409 `Only draft purchase orders can be edited` |
| `POST /api/v1/admin/purchase-orders` | ADMIN | 201 | 400 duplicate product, 404 supplier/product |
| `POST .../{id}/submit`, `/cancel`, `/receipts` | ADMIN | 200 | 400, 404, 409 |
| `GET /api/v1/admin/inventory/reorder-suggestions?lowStockThreshold=5` | ADMIN | 200 | 400 `{"error":"lowStockThreshold must be at least 1"}`, 400 `{"error":"lowStockThreshold must be at most 536870911"}` |
| `POST /internal/v1/stock/reservations` | BACKEND | 201 | 400, 404/409 with `productId`, 409 |
| `POST /internal/v1/stock/reservations/{id}/confirm` `{orderId}` | BACKEND | 200 | 404, 409 |
| `POST /internal/v1/stock/reservations/{id}/release` | BACKEND | 200 `{reservationId,status:"RELEASED"}`; unknown id stores a tombstone | 409 |
| `POST /internal/v1/stock/adjustments` | BACKEND | 201 movement + `ledgerVersion` | 400, 404, 409 |
| `PUT /internal/v1/stock/items/{productId}` | BACKEND | 201 created / 200 existing | 400 |
| `DELETE /internal/v1/stock/items/{productId}` | BACKEND | 204 | |
| `GET /internal/v1/stock/items/{productId}` | BACKEND | 200 | 404 `Product not found` |
| `GET /internal/v1/stock/movements?productId&page&size` | BACKEND | 200 page newest first | 400 |
| `GET /v3/api-docs` | public | OpenAPI 3.1 document, `servers[0].url` from `X-Forwarded-*`/`Host` | |
| `GET /actuator/health`, `/actuator/health/liveness`, `/actuator/health/readiness` | public | see section 9 | |
| `GET /actuator/prometheus` | public | Prometheus text | |
| `GET /actuator/info`, `GET /actuator` | authenticated, when exposed | 404 / links | |

Every stock endpoint answers 503 `{"message":"Stock ledger not initialised"}` until the
startup import has finished. Reorder suggestions sum quantities in 64 bits.

The OpenAPI document is `openapi.json`, served as checked in apart from `servers[0].url`.
Update it together with the API; `/v3/api-docs.yaml` is not served (404).

### Error bodies

| Cause | Status | Body |
| --- | --- | --- |
| Business error | 4xx/503 | `{"message":"..."}` |
| Stock error naming a product | 404/409 | `{"message":"...","productId":1}` (`productId` omitted when null) |
| Field validation | 400 | `{"field":"message", ...}`; with two failing rules on one field, always the same message |
| Invalid argument (bad path/query value, out-of-range parameter) | 400 | `{"error":"..."}`, e.g. `For input string: "x"`, `No enum constant <type>.<value>` |
| Database unreachable (no pooled connection within 5 s, connection-class SQL state) | 503 | `{"message":"Database unavailable"}` |
| Unreadable JSON, wrong type, unknown enum, missing body | 400 | Error page `{"timestamp","status","error","path"}` |
| Unsupported `Content-Type` | 415 | Error page |
| Unknown path (authenticated) | 404 | Error page |
| Wrong method | 405 | Error page |
| Anything else | 500 | Error page |

### JSON conventions

- Field order is fixed per DTO; absent optional fields are written as `null`, and clients
  rely on it. Validation maps use a fixed hash-based field order (`error::hash_ordered`).
- Date-times are zone-less ISO-8601 with fraction digits only as needed
  (`2026-11-10T12:00:00`, `2026-11-10T12:00:00.12345`). The service clock ticks in
  microseconds and is always UTC.
- Decimals keep their scale: a value read from the database has the column's scale (`1.50`,
  `640.00`), a value echoed from the request in the same response keeps the request's scale.
- Types are strict: `"42"` for a number or `1.0` for an integer is rejected with the 400 error
  page. Unknown JSON properties are ignored.

## 3. Database

PostgreSQL only, schema `warehouse` (from `currentSchema=` of the JDBC-style datasource URL).
Migrations `V1`-`V7` live in `migrations/`. Tables: `shipments`, `shipment_lines`,
`warehouse_locations`, `location_products`, `tracking_events`, `return_requests`,
`return_items`, `suppliers`, `purchase_orders`, `purchase_order_lines`, `purchase_receipts`,
`notification_outbox`, `order_locks`, `event_cursors`, `processed_events`, `stock_items`,
`stock_movements`, `stock_reservations`, `stock_reservation_lines`, `stock_restores`,
`stock_level_outbox`.

The migration history is kept in `warehouse.flyway_schema_history` in Flyway's format (same
table, CRC32 checksums, schema-creation marker row, PostgreSQL advisory lock, validation of
already applied checksums), so existing databases keep working and Flyway can still read them.
`sqlx migrate` is not used. Never edit an applied migration.

`version` columns are incremented on every update of `shipments`, `return_requests` and
`purchase_orders`; `updated_at` is set on every update and `created_at` on insert; filling the
lines of a pre-1.5.0 shipment is a bulk update that leaves `version` and `updated_at` alone.

Pool: at most 3 connections, 1 idle minimum, idle connections closed after 2 minutes, a
request waits at most 5 s for a connection (then 503), including opening a new one.

## 4. Calls to the backend

Base URL `BACKEND_BASE_URL`, connect timeout 2 s, read timeout 10 s, headers
`X-Service-Token`, `Accept: application/json`, `X-Request-Id` and `traceparent`.

| Call | Use |
| --- | --- |
| `GET /internal/v1/orders/{id}` | release, pick list, returns, conflict checks |
| `GET /internal/v1/orders?status=PAID&fulfilment=NONE&page&size` | queue |
| `GET /internal/v1/orders?status=PAID&fulfilment=AWAITING_PICK&page=0&size=100` | adoption |
| `GET /internal/v1/orders?ids=1,2,3` | reconciliation, legacy lines |
| `PUT /internal/v1/orders/{id}/fulfilment` `{"state"}` | backend mirror, one forward step per call |
| `POST /internal/v1/orders/{id}/warehouse-cancel` | warehouse cancel |
| `POST /internal/v1/orders/{id}/refunds` `{"requestId","amount","reference"}` | return refund |
| `GET /internal/v1/products?ids=...` and `GET /internal/v1/products` | purchase orders, reorder suggestions |
| `POST /internal/v1/inventory/levels` `{"levels":[...]}` | stock projection push |
| `GET /internal/v1/inventory/export?afterProductId&limit=500` | one-time ledger import |
| `GET /internal/v1/orders/by-reservation/{id}` | reaper |
| `POST /internal/v1/notifications` `{"requestId","username","template","properties"}` | notification outbox |
| `GET /internal/v1/jwks.json` | JWT keys |
| `GET /internal/v1/events?after&limit=100&types=order.cancelled,stock.restore-requested` | event feed |

Backend 4xx keep status and `message` (reason phrase when the body has none); 401 (rejected
service token), 5xx, connection failures, timeouts and empty bodies become 503
`{"message":"Backend unavailable"}`.

No backend call is made while a transaction or a pooled connection is held. A write that moves
the backend (release, a transition that advances the order's aggregate, a warehouse
cancellation) runs its transaction up to the call, rolls it back, makes the call, records the
state the backend reached in `order_locks.mirrored_state`, and runs the transaction again,
which then persists without calling. Every write to one order's parcels holds an in-process
per-order guard across both transactions, so the second one sees the state the first
validated; the row locks and the validation are repeated in it. The refund of a return and the
product lookup of a purchase order are made before their transactions. Slow backend calls
therefore cannot exhaust the 3-connection pool (the stock API used at checkout stays
available).

Request ids are name-based UUIDs (MD5, version 3, no namespace) of `refund-<returnId>`,
`return-<returnId>` and `purchase-order-<poId>-<requestId>`, so retries are idempotent.

## 5. Background work

| Job | Default interval | Notes |
| --- | --- | --- |
| Event feed poll | `PT5S` | only with `EVENTS_TRANSPORT=feed`, after the ledger is ready, up to 10 pages of 100; an event without `id` is logged and skipped |
| Broker listener | continuous | only with `EVENTS_TRANSPORT=broker`, reconnects every 5 s |
| Shipment reconciler | `PT10M` | cancellations, adoption of orders older than 2 min, legacy lines in batches of 100 |
| Carrier simulator | `PT2M` (`PT30S` with `local`/`demo`) | one scan per simulated parcel per interval |
| Notification retry | `PT30S` | exponential backoff 30 s doubling up to 30 min, 10 attempts |
| Notification dispatch | after each commit | one dispatch task |
| Stock level push | after each commit, retry `PT5S` | newest level per product, batches of 100, 20 batches per run |
| Reservation reaper | `PT30S`, timeout `PT2M` | asks `orders/by-reservation`, confirms or releases |
| Stock import | once at start-up | backoff 1 s doubling to 30 s |

Every scheduled job waits one interval before its first run (fixed delay). A scheduled run
that panics is logged and the schedule continues; the continuous tasks (notification dispatch,
stock level push, ledger import, broker listeners) are supervised and restarted after a panic
(1 s, doubling up to 1 min; back to 1 s after a run of 1 min or more).

## 6. Event transports and the broker

`EVENTS_TRANSPORT=feed` (default) polls the backend feed. `EVENTS_TRANSPORT=broker` reads the
Artemis queue instead; the stack's full profile and production use `broker`.

The service consumes the queue with **AMQP 1.0** (`fe2o3-amqp`) on the broker's multi-protocol
acceptor (61616), configured by `SPRING_ARTEMIS_BROKER_URL` (`tcp://host:port` is read as host
and port), SASL PLAIN with `SPRING_ARTEMIS_USER`/`_PASSWORD`, and the fully qualified queue
name `<address>::<address>.warehouse-service`.

| Situation | Outcome |
| --- | --- |
| Event processed and committed | `accepted` after the database commit |
| Malformed or unprocessable event, or a bug | `modified` with `delivery-failed=true`: the broker counts the attempt, waits the redelivery delay (1, 2, 4, 8 s) and dead-letters after 5 attempts |
| Infrastructure failure (database unreachable or failing, ledger not ready) | retried in process after 1, 2, 4, 8 and 16 s, then `released`, which the broker redelivers without counting a failed delivery; such messages are never dead-lettered, so a short database outage does not lose cancellations or restores |
| Message body | `amqp-value` string (Artemis converts core text messages) |
| Trace context | application property `traceparent` |
| Concurrency | `EVENTS_BROKER_CONCURRENCY` receiver links, each with link credit 1 |
| Ledger import still running | receivers attach only once the ledger is ready, so no delivery attempt is used up meanwhile |

## 7. Correlation ids, logging and tracing

- `X-Request-Id` kept when it matches `[A-Za-z0-9._-]{1,128}`, otherwise a new UUID; returned
  on every response including 401/403.
- `traceparent` `00-<32 hex>-<16 hex>-<2 hex>` with non-zero ids: its trace id is kept,
  otherwise a random one; every request gets a new span id.
- Backend calls send `X-Request-Id` and a child `traceparent` (same trace id, new parent id,
  flags `01`). With tracing on, the client span's `traceparent` with its sampled flag.
- Feed and broker events run under the event's `requestId`/`traceId`; outbox deliveries, level
  pushes and reaped reservations under the stored `correlation_id`/`traceparent`; scheduled
  runs under generated ids.
- Logs: human-readable lines with `[traceId,requestId]`; with
  `LOGGING_STRUCTURED_FORMAT_CONSOLE=ecs` one ECS JSON object per line with `requestId`,
  `traceId` and `spanId` fields. Logger names are Rust module paths.
- Panics are logged through the same logger (`Panic at <file:line:col>: <message>`); a
  panicking handler answers the 500 error page instead of dropping the connection.
- Tracing (`TRACING_ENABLED`, `TRACING_OTLP_ENDPOINT`, `TRACING_SAMPLING_PROBABILITY`): OTLP
  HTTP/protobuf, service name `warehouse-service`, parent-based ratio sampler; server spans
  `http <method> <route>`, client spans for backend calls, `CONSUMER` spans `process <type>`,
  `PRODUCER` spans `send <TEMPLATE>`, `push stock levels` and `reap reservation`, root spans for
  carrier and reconciler runs. Feed polls and outbox retries are not recorded (an unsampled
  context, so their backend calls send flags `00`).

## 8. Configuration

Profiles come from `SPRING_PROFILES_ACTIVE` (comma-separated; the name is kept for
compatibility with existing deployments):

| Profile | Effect |
| --- | --- |
| (none) | Postgres `localhost:5432/testdb`, backend `http://localhost:4001`, token `local-warehouse-token` |
| `local` | same plus demo data and carrier step `PT30S` |
| `docker` | Postgres `postgres:5432/testdb`, backend `http://backend:4001`, `WAREHOUSE_SERVICE_TOKEN` and `BACKEND_SERVICE_TOKEN` required (start-up fails without them) |
| `demo` | demo suppliers, demo location split, carrier step `PT30S` |

Environment variables read: `SPRING_DATASOURCE_URL` (JDBC-style URL, `currentSchema`
honoured), `SPRING_DATASOURCE_USERNAME`, `SPRING_DATASOURCE_PASSWORD`,
`SPRING_DATASOURCE_HIKARI_MAXIMUM_POOL_SIZE`, `BACKEND_BASE_URL`, `BACKEND_CONNECT_TIMEOUT`,
`BACKEND_READ_TIMEOUT`, `WAREHOUSE_SERVICE_TOKEN`,
`BACKEND_SERVICE_TOKEN`, `JWT_JWKS_REFRESH_INTERVAL`, `WAREHOUSE_EVENTS_ENABLED`,
`WAREHOUSE_EVENTS_POLL_INTERVAL`, `EVENTS_TRANSPORT`, `EVENTS_BROKER_ADDRESS`,
`EVENTS_BROKER_CONCURRENCY`, `SPRING_ARTEMIS_BROKER_URL`, `SPRING_ARTEMIS_USER`,
`SPRING_ARTEMIS_PASSWORD`, `WAREHOUSE_RECONCILE_ENABLED`, `WAREHOUSE_RECONCILE_INTERVAL`,
`WAREHOUSE_NOTIFICATIONS_RETRY_ENABLED`, `WAREHOUSE_NOTIFICATIONS_RETRY_INTERVAL`,
`WAREHOUSE_CARRIER_ENABLED`, `WAREHOUSE_CARRIER_STEP_INTERVAL`,
`WAREHOUSE_STOCK_IMPORT_ENABLED`, `WAREHOUSE_STOCK_PUSH_RETRY_ENABLED`,
`WAREHOUSE_STOCK_PUSH_RETRY_INTERVAL`, `WAREHOUSE_RESERVATION_REAPER_ENABLED`,
`WAREHOUSE_RESERVATION_REAPER_INTERVAL`, `WAREHOUSE_RESERVATION_CONFIRM_TIMEOUT`,
`WAREHOUSE_SEED_DEMO_DATA`, `MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE`,
`LOGGING_STRUCTURED_FORMAT_CONSOLE`, `TRACING_ENABLED`, `TRACING_OTLP_ENDPOINT`,
`TRACING_SAMPLING_PROBABILITY`, `SERVER_PORT`. The `SPRING_*` names are kept for
compatibility with existing deployments. Durations accept ISO-8601 (`PT5S`) and the simple
form (`10s`, `500ms`, `2m`, or plain milliseconds); booleans accept true/on/yes/1 and
false/off/no/0.

Bug mode (`APP_BUG_MODE`, default off) switches on planted defects for manual-testing
training; start-up logs a WARN when it is on. With `APP_DEPLOYMENT=production` (trimmed,
case-insensitive) bug mode is a configuration error and the process exits non-zero:
`APP_BUG_MODE must be off in production: it plants defects for training`.

## 9. Health and metrics

- `/actuator/health`: `{"status":"UP","groups":["liveness","readiness"]}`; `DOWN` with 503 when
  the database does not answer. The ledger component `IMPORTING` is ordered after `UP`, so this
  stays 200 during the import.
- `/actuator/health/readiness`: `{"status":"UP"}`, or 503 `{"status":"IMPORTING"}` until the
  ledger is imported.
- `/actuator/health/liveness`: `{"status":"UP"}`.
- `Content-Type: application/vnd.spring-boot.actuator.v3+json` (the actuator media type
  clients negotiate on).
- `/actuator/prometheus`: `warehouse_outbox_pending`, `warehouse_outbox_failed_total`,
  `stock_outbox_pending`, `stock_reservations_reaped_total`, `http_server_requests_seconds`
  (`_count`, `_sum`, `_max` by `method`, `uri`, `status`, `outcome`, `exception`),
  `process_uptime_seconds`, `process_start_time_seconds`. `uri` is the matched route template
  (`/**` for a 404, `UNKNOWN` for any other unmatched request); `method` is a standard method or
  `OTHER`, so clients cannot create label values (the server span name uses the same method
  value). The stack's alerts and dashboards query these names.

## 10. Container contract

- Built on `rust:1.100-trixie`, runs on `gcr.io/distroless/cc-debian13:nonroot` as user 65532,
  port 4003.
- The stack's Compose healthchecks run `bash` with `/dev/tcp` inside the container, so the
  image carries `/bin/bash` and its one extra library (`libtinfo.so.6`).
- `/warehouse-service-rs healthcheck` makes one `GET /actuator/health/readiness` on
  `127.0.0.1:$SERVER_PORT` (default 4003) with a 3 s timeout and exits 0 on a 200, 1 otherwise.
  The image's `HEALTHCHECK` runs it; `bash` stays in the image until the stack's Compose
  healthchecks switch to the subcommand.
- Every other command-line argument is ignored, so older Compose files that pass
  `command: ["-Xmx64m"]` keep working.
- `scripts/native-smoke.sh <image>` boots the image against Postgres and a stub backend and
  checks the contract above; CI runs it on every change.
