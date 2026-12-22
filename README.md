# Scripts Pulse (Progress Watcher)

Website, documentation and live demo: [scriptpulse.net](https://scriptpulse.net)

A single Go process that accepts progress of multi-level processes over HTTP, RabbitMQ or Kafka, stores the history in PostgreSQL and serves it through an HTTP API and websockets. RabbitMQ and Kafka are optional ingest transports; there is no external websocket broker.

Websocket subscribers live in the memory of the process, so run exactly one instance: the database would be shared, but the sockets would not.

## Layout

```
cmd/app/main.go              entry point: config, Echo, background loops
infra/db.go                  GORM + pgx connection
internal/api/                routes, handlers, DTOs, auth middleware
internal/engine/             ingest, read, tree roll-up, tickets, read tokens, cleanup
internal/hub/                in-process websocket fan-out
internal/ingest/             shared in-memory ingest queue (validation + hand-off)
internal/transport/          RabbitMQ and Kafka consumers
internal/db/models/          GORM models (they never create the schema)
migrations/                  golang-migrate SQL, one up/down pair per prefix
docs/                        swag output: docs.go, swagger.json, swagger.yaml
```

The schema is created only by `golang-migrate`; `AutoMigrate` is not used. `check_migrations.sh` verifies that every migration prefix has exactly one `up` and one `down` file.

## Running locally

You need Go and the `migrate` CLI (`github.com/golang-migrate/migrate/v4/cmd/migrate`, built with the `postgres` tag).

```bash
cp .env.example .env
./run_migrations.sh up
go run ./cmd/app
```

Regenerate the OpenAPI spec (run it after changing any handler annotation):

```bash
swag init -d ./cmd/app,./internal --output docs
```

Swagger UI: `http://127.0.0.1:8080/swagger/index.html` (no token needed).

`TestQueueTransports` additionally needs `RABBITMQ_URL` and `KAFKA_BROKERS` pointing at running brokers and is skipped otherwise. Tests need a PostgreSQL database; they drop and recreate the `public` schema. Defaults: user `test_user`, password `secret`, database `progress_watcher`, host `127.0.0.1`, port `54329`. Override with `DB_*` variables.

```bash
go test ./...
```

## Container

```bash
docker compose up --build
```

`entrypoint.sh` applies migrations before starting the process. The process itself never runs migrations.

## Configuration

| Variable | Meaning |
| --- | --- |
| `APP_PORT` | HTTP port, default `8080` |
| `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, `DB_NAME`, `DB_SSLMODE` | PostgreSQL connection |
| `API_TOKEN` | Write token for source services (required) |
| `MAIN_API_KEY` | Admin key for managing read tokens (required) |
| `WS_TICKET_TTL` | Websocket ticket lifetime in seconds, default `60` |
| `LOG_LEVEL` | `info` (default) or `debug` |
| `EVENT_TTL` | Go duration; delete history events older than this. Empty disables it |
| `FINISHED_TREE_TTL` | Go duration; delete finished trees older than this. Empty disables it |
| `STALE_IN_PROGRESS_TTL` | Seconds; close `in_progress` processes that received no message for this long. Empty disables it |
| `RABBITMQ_URL` | AMQP URL, e.g. `amqp://user:pass@host:5672/`. Setting it enables the RabbitMQ consumer |
| `RABBITMQ_QUEUE` | Queue to consume, default `progress_watcher` (declared durable if missing) |
| `RABBITMQ_PREFETCH` | Unacknowledged messages in flight, default `100` |
| `KAFKA_BROKERS` | Comma-separated brokers. Setting it enables the Kafka consumer |
| `KAFKA_TOPIC` | Topic to consume, default `progress_watcher` |
| `KAFKA_GROUP_ID` | Consumer group, default `progress-watcher` |
| `CORS_ORIGIN` | Comma-separated browser origins allowed to read |

A `.env` file next to the process is loaded automatically.

## Authentication

| Caller | Secret | Allowed |
| --- | --- | --- |
| Source service | `API_TOKEN` (environment) | write and read |
| Reader (frontend or its backend) | read token (database) | read and websocket |
| Administrator | `MAIN_API_KEY` in the `X-Main-Api-Key` header | manage read tokens |

`API_TOKEN` is never stored in the database. It is compared with the `Authorization: Bearer` header and is never logged.

### Read tokens

Read tokens live in the `read_tokens` table (`id`, `name`, `token_hash`, `created_at`, `revoked_at`). Only the SHA-256 hash is stored; the plaintext is shown once, when the token is created. A revoked token stops working immediately. A read token cannot write: `POST` and `DELETE` on processes return `403`.

```bash
# create (the response contains the plaintext token once)
curl -s -X POST http://127.0.0.1:8080/api/v1/admin/read-tokens \
  -H "X-Main-Api-Key: $MAIN_API_KEY" -H "Content-Type: application/json" \
  -d '{"name":"dashboard"}'

# list (token values are never returned)
curl -s http://127.0.0.1:8080/api/v1/admin/read-tokens -H "X-Main-Api-Key: $MAIN_API_KEY"

# revoke
curl -s -X DELETE http://127.0.0.1:8080/api/v1/admin/read-tokens/1 -H "X-Main-Api-Key: $MAIN_API_KEY"
```

API errors: `401` missing or invalid secret, `403` the token scope is not allowed, `404` not found, `422` validation failed. Error body: `{"error": {"code": "...", "message": "..."}}`.

## Ingesting progress

`POST /api/v1/processes` with `Authorization: Bearer <API_TOKEN>`:

```json
{
  "eventId": "optional idempotency uuid",
  "processId": "36 characters",
  "parentProcessId": "36 characters, or omit",
  "status": "pending",
  "title": "title",
  "actionTitle": "",
  "progress": 0,
  "errorMessage": null,
  "startTs": 1680243347,
  "endTs": null,
  "ttl": 86400,
  "labels": [{"name": "team", "value": "backend"}],
  "subprocesses": []
}
```

```bash
curl -s -X POST http://127.0.0.1:8080/api/v1/processes \
  -H "Content-Type: application/json" -H "Authorization: Bearer $API_TOKEN" \
  -d '{"processId":"10000000-0000-0000-0000-000000000001","status":"in_progress","title":"demo"}'
```

- `ttl` is how many seconds a finished process tree stays in the history. It must be at least `60` (and at most 10 years); a smaller value is rejected with `422`. Omitted or `null` means the tree is kept forever. A tree has **one** `ttl`: the largest value sent for any of its nodes applies to the whole tree (root and all subprocesses), so a larger `ttl` arriving on a subprocess spreads to the rest, and a smaller one never shortens it. When an update message has no `ttl`, the stored value is left as it is; there is no way to clear it. The value is returned as `ttl` in process responses.
- `subprocesses` is the same object, nested recursively, up to 8 levels per request.
- An unknown `parentProcessId` is rejected with `422`.
- A repeated `eventId` is not written to the history twice and is not broadcast again.
- A tree has one label set, stored on the root and on every descendant. Labels sent on any node are added to the whole tree; a request cannot remove a label.

### Queue transports

RabbitMQ and Kafka deliver the same JSON body as `POST /api/v1/processes`, with no HTTP authentication (broker access control applies). Each transport starts only when it is configured; both can run at the same time together with HTTP, and all of them feed the same ingest queue and the same validation.

- A message is acknowledged (RabbitMQ) or its offset committed (Kafka) once it is on the in-memory ingest queue, the same guarantee as the `202` response of the HTTP endpoint. If the queue is full, the consumer waits instead of dropping the message.
- Malformed or invalid messages (bad JSON, failed validation, unknown `parentProcessId`) are logged and dropped, so they are not redelivered forever.
- Order matters for parent/child trees. With Kafka, use the root `processId` as the message key so one tree stays in one partition. Use a single RabbitMQ consumer queue per service.
- `eventId` makes redelivery safe: a repeated event is not written twice.

### Tree roll-up

After a node is written, every ancestor up to the root is recalculated from its direct children. Progress is the arithmetic mean of the children's progress, rounded to 4 decimal places.

| Direct children | Parent status | Progress | `endTs` |
| --- | --- | --- | --- |
| all `done` | `done` | 100 | now, if empty |
| any `error`, none `pending` or `in_progress` | `error` | mean | now, if empty |
| otherwise | `in_progress` | mean | cleared |

A node without children keeps the status and progress sent by the source; `done` sets progress to 100. Each ancestor also carries counters over its direct children: `total`, `pending`, `in_progress`, `done`, `error`.

## Reading

Read endpoints accept `API_TOKEN` or a read token. Deletion accepts only `API_TOKEN`.

| Method | Behaviour |
| --- | --- |
| `GET /api/v1/processes` | Current roots. Filters: `status`, `labelName`/`labelValue`, `title`, `processId`, `parentProcessId`, `error`, `from`, `to`, `sort`, `order`, `page`, `limit`. Without a parent filter only roots are returned |
| `GET /api/v1/processes/{processId}` | Snapshot, direct children, labels, counters. `?tree=1` returns the nested tree up to depth 8 |
| `GET /api/v1/processes/{processId}/events` | Change history of the node, newest first |
| `GET /api/v1/labels` | Known labels |
| `DELETE /api/v1/processes/{processId}` | Delete the node and its descendants (`API_TOKEN` only) |

`limit` defaults to 100, maximum 500.

## Websocket

A browser cannot set the `Authorization` header on a websocket, so there are two ways in:

1. `POST /api/v1/ws-tickets` (with `API_TOKEN` or a read token), optional body `{"processId": "..."}`. The response has `ticket` and `expiresAt`. Then connect to `GET /ws?ticket=...`. A ticket is random, stored as a hash, short-lived (`WS_TICKET_TTL`) and single-use.
2. Connect with a read token directly: `GET /ws?token=<read token>` or an `Authorization: Bearer <read token>` header on the upgrade request.

The server then sends JSON text frames:

```json
{"type": "ready"}
{"type": "snapshot", "processes": []}
{"type": "update", "nodes": [], "ts": 1680243347}
{"type": "ping"}
```

`snapshot` is sent right after connecting: current roots, or the requested node and its descendants when the ticket is bound to a `processId`. `update` contains the nodes changed by one write, including recalculated ancestors. A subscriber of a specific `processId` receives an update when that node, one of its ancestors or one of its descendants changed.

The server pings every 20 seconds and closes the connection if the client misses two pongs in a row. Each connection has a short outgoing buffer; a client that does not drain it is disconnected and must reload through HTTP and request a new ticket. A slow subscriber never delays the source's `POST`.

## Garbage collection

A background job runs every minute. It deletes finished trees whose `ttl` has expired, together with their subprocesses, history events and labels nobody uses any more. The time is counted from the moment the tree finished (the later of its last update and its `endTs`); for a tree closed automatically by `STALE_IN_PROGRESS_TTL` (status `auto_done`) it is counted from that closing. A tree that is still running is never removed, and a tree without `ttl` is kept forever. `EVENT_TTL` and `FINISHED_TREE_TTL` (see Configuration) are applied by the same job.

## Operations

- `GET /healthz` — the process is alive (no auth).
- `GET /readyz` — `SELECT 1` against PostgreSQL succeeds.
- Structured log to stdout (time, level, `processId`, `eventId`, error). Tokens and tickets are never logged.

## OpenAPI

Every HTTP endpoint except `/healthz`, `/readyz` and `/ws` is described by `swag` annotations on its handler; the API metadata is in `cmd/app/main.go`. The generated spec lives in `docs/`. The `publish-swagger-docs` CI job regenerates it and publishes `docs/swagger.json` to DocHub on pushes to `develop` and `release/*` (`DOCS_HUB_BASE_URL`, `DOCS_HUB_SERVICE_SLUG`, and the masked `DOCS_HUB_TOKEN` CI variable).

## License

[MIT](LICENSE)
