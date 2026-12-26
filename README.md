# Broker

Broker stores queues in PostgreSQL and exposes them over HTTP (gin). All queues share one
`messages` table. Each message is a base64 value with a monotonically increasing `id`, so
order is FIFO per queue. Zookeeper routes client requests to brokers.

## Storage model

```sql
queues(name TEXT PRIMARY KEY, is_master BOOLEAN NOT NULL DEFAULT false, created_at TIMESTAMPTZ DEFAULT now())
messages(id BIGSERIAL PRIMARY KEY, queue TEXT NOT NULL REFERENCES queues(name) ON DELETE CASCADE, value BYTEA NOT NULL)
INDEX messages_queue_id_idx ON messages(queue, id)
```

- No dynamic DDL. Queue names are validated and never interpolated into SQL.
- Pop, front and ack use single statements or short transactions. There is no process-wide lock.
  `FOR UPDATE SKIP LOCKED` lets concurrent consumers take different messages.
- Deleting a key cascades to its messages.
- **Legacy tables.** Brokers from the old version created one table per queue. On startup the
  broker lists those tables (any table with `id` and `value` columns, other than `queues` and
  `messages`) and logs a WARNING. It never drops or migrates them. Move their rows into
  `messages` by hand, then drop the old tables. Keys with the same names as legacy tables
  conflict with the new `queues` rows.

## Key names

A key must match `^[A-Za-z0-9_-]{1,63}$`. Anything else gets `400`. Numeric names such as `0`
are valid.

## HTTP API

All responses are JSON. Errors are `{"error": "<message>"}`. Values are base64 strings
(Go `[]byte` encoding). Request bodies over `max_body_bytes` get `413`.

| Method | Path | Body | Success | Other statuses |
|---|---|---|---|---|
| GET | `<health_check_path>` (default `/healthz`) | | `200 {"message":"ok"}` | `503 {"error"}` if the DB ping fails |
| GET | `/metrics` | | Prometheus text | |
| POST | `/key` | `{"key","isMaster"}` (`isMaster` optional, default false) | `200 {"message":"ok","key"}` | `400`, `409` exists |
| DELETE | `/key/:key` | | `200 {"message":"ok"}` | `400`, `404` |
| GET | `/keys` | | `200 {"keys":[{"key","isMaster","depth"}]}` | |
| POST | `/key/:key/set_master` | `{"masterStatus":bool}` (required) | `200 {"message":"ok"}` | `400`, `404` |
| POST | `/key/:key/push` | `{"value": base64}` | `200 {"message":"ok"}` | `400`, `404` |
| POST | `/key/:key/push_batch` | `{"values": [base64]}` (non-empty) | `200 {"count":N}` (one transaction) | `400`, `404` |
| POST | `/key/:key/pop` | none | `200 {"message":"ok","key","value"}` | `204` empty body if queue empty, `404` |
| POST | `/key/:key/ack` | `{"value": base64}` | `200 {"message":"ok"}` | `409` empty queue or front value differs, `404` |
| POST | `/key/:key/export` | none | `200 {"values":[base64]}` ordered, **non-destructive** | `404` |
| POST | `/import` | `{"key","isMaster","values":[base64]}` | `200 {"message":"ok","key"}` (one transaction) | `400`, `409` exists |
| GET | `/front` | none | `200 {"key","value"}` (atomic pop from a master) | `204` empty body if no master has messages |

Status summary: `400` bad input, `401` missing or wrong API key, `404` unknown key or route,
`405` wrong method, `409` conflict, `413` body too large, `503` storage unavailable.
A `503` body is always `{"error":"storage unavailable"}` (details go to the log), except the
health check, which returns the ping error text.

Semantics:
- **Ack** deletes the front message only when its value equals the request value. It is
  a check-and-delete, so a stale or duplicate ack cannot remove the wrong message.
- **Front** visits masters in name order and starts each call one master further than the last
  (round-robin per broker instance). A busy master does not starve the others.
- **Export** does not change the queue. To move a queue, export, import on the target, verify,
  then `DELETE /key/:key` on the source.
- **Import** is all or nothing. A failure, including an existing key, leaves the database unchanged.

## Authentication

If `API_KEY` (env) or `api_key` (config) is non-empty, every route except the health check and
`/metrics` requires the header `X-API-Key: <key>`. Otherwise it returns `401`. An empty key
disables auth and logs a WARNING at startup.

## Metrics

`/metrics` includes the gin request metrics (namespace = `name`) and these counters:
`<name>_messages_pushed_total` (push and push_batch), `<name>_messages_popped_total` (pop and
front), `<name>_messages_acked_total` (ack).

## Configuration

`config/config.yml` is read from `./config` (relative to the working directory).

| Key | Default | Notes |
|---|---|---|
| `name` | `broker` | Prometheus namespace, `^[a-zA-Z_:][a-zA-Z0-9_:]*$` |
| `port` | required | HTTP listen port on 0.0.0.0 |
| `health_check_path` | `/healthz` | Must start with `/` |
| `log_level` | `info` | `trace`, `debug`, `info`, `warn`, `error` |
| `api_key` | empty | Prefer env `API_KEY` |
| `max_body_bytes` | `4194304` (4 MiB) | Larger bodies get `413` |
| `shutdown_timeout` | `10s` | Graceful drain time on SIGINT/SIGTERM |
| `postgres.host` | required | |
| `postgres.port` | required | |
| `postgres.user` | required | |
| `postgres.password` | required | Prefer env `POSTGRES_PASSWORD` |
| `postgres.dbname` | required | |
| `postgres.sslmode` | `disable` | Passed to lib/pq |
| `postgres.max_open_conns` | `20` | `0` means default |
| `postgres.max_idle_conns` | `5` | `0` means default |

Startup fails with a message naming every missing required value or invalid value.

Environment variables:

| Variable | Overrides |
|---|---|
| `API_KEY` | `api_key` |
| `POSTGRES_PASSWORD` | `postgres.password` |

The DSN is built from URL-escaped fields, so passwords with spaces, quotes or `@` work.

## Build and run

```bash
make resolve   # go mod tidy + vendor
make lint      # go vet ./...
make build     # bin/broker
make run       # ./bin/broker, reads ./config/config.yml
```

## Tests

```bash
make test                                   # unit tests only; DB tests are skipped
TEST_DATABASE_URL='postgres://user:pass@localhost:5432/broker_test?sslmode=disable' make test
```

- Unit tests (always run): key validation, config validation and defaults, DSN escaping, and the
  router with a fake store (every route, status codes, body limit, auth, error mapping).
- Integration tests (need `TEST_DATABASE_URL`): FIFO order, ack mismatch, duplicate key,
  push_batch and depth, non-destructive export, import rollback (uses a temporary trigger on
  `messages`, dropped afterwards), import of an existing key, `front` rotating between masters,
  and legacy tables being kept.

Point `TEST_DATABASE_URL` at a scratch database. The tests create and delete their own keys. The
front-rotation test skips if the database already has master keys.
