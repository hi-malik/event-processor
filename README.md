# event-processor

Small async service that ingests transaction events over HTTP, drops them on a
queue, and a worker pulls them off, converts the amount to USD, and writes the
result to Postgres.

Stack: Python 3.12, FastAPI, Redis Streams, Postgres, SQLAlchemy (async),
httpx, tenacity, prometheus_client.

## Run

```bash
docker compose up --build
```

Compose brings up five containers: postgres, redis, a tiny mock currency-rates
server, the API, and one worker. Only the API (`:8000`) and worker metrics
(`:9100`) are bound to the host; postgres and redis stay on the internal
network so they don't fight with anything you have installed locally.

Quick sanity check:

```bash
curl -X POST localhost:8000/events -H 'content-type: application/json' \
  -d '{"id":"e1","user_id":"alice","amount":"100","currency":"EUR","timestamp":"2026-05-27T08:00:00Z"}'

curl -X POST localhost:8000/events -H 'content-type: application/json' \
  -d '{"id":"e2","user_id":"alice","amount":"50","currency":"USD","timestamp":"2026-05-27T08:01:00Z"}'

# Re-send e1 with a bogus amount; it should be dropped silently by dedup.
curl -X POST localhost:8000/events -H 'content-type: application/json' \
  -d '{"id":"e1","user_id":"alice","amount":"99999","currency":"EUR","timestamp":"2026-05-27T08:00:00Z"}'

curl localhost:8000/users/alice/summary
# {"user_id":"alice","transaction_count":2,"total_usd":"158.6957"}
```

## Tests

```bash
pip install -r requirements.txt
pytest -q
```

Unit tests cover the two non-trivial pieces of logic: dedup (against an
in-memory SQLite using the same `INSERT ... ON CONFLICT DO NOTHING` path the
worker uses) and currency conversion (with `httpx.MockTransport` so the
tenacity retry path runs without a network).

## API

- `POST /events` - takes the event JSON, returns 202 once it's on the queue.
- `GET /users/{user_id}/summary` - count and USD total.
- `GET /users/{user_id}/transactions?from=&to=&limit=&cursor=` - newest first,
  cursor-paginated. The cursor is base64'd `(event_ts, id)` so it's stable
  even when many events share a timestamp.
- `GET /healthz`, `GET /metrics`.

Event shape:

```json
{
  "id": "string, unique per transaction",
  "user_id": "string",
  "amount": "decimal as string",
  "currency": "ISO-4217",
  "timestamp": "RFC3339"
}
```

## Why Redis Streams for the queue

100 events/sec sustained with 1k bursts is well inside what a single Redis
node will do without breaking a sweat. The Streams API gives me three things
I actually need without extra moving parts:

1. Durable buffer between producer and consumer (`XADD` + `XLEN`).
2. Consumer groups with a Pending Entries List, which is just at-least-once
   delivery with an ACK call (`XREADGROUP` + `XACK`).
3. `XAUTOCLAIM` to pick up messages a crashed worker never ACKed.

RabbitMQ would also work but is more to operate. Kafka would be overkill at
this scale - I don't want to think about partition counts or rebalances for
1k events/sec. A Postgres-backed queue would couple the queue's failure
modes to the store I'm trying to protect from queue backpressure, which felt
wrong.

## Delivery semantics

At-least-once delivery, idempotent writes. The event `id` is the primary key
of the `transactions` table and inserts go through `ON CONFLICT DO NOTHING`,
so a redelivery (or a client retry that produces the same `id` twice) is a
no-op write. That gives effectively exactly-once at the storage layer
without paying for real exactly-once, which would mean a two-phase commit
across the queue, the DB, and the rates API. Not worth it at this scale.

## When things break

Three regimes, three behaviours:

- Bad payload, unknown currency, etc. - classified as a permanent error.
  ACK, move the message to a dead-letter stream (`transactions_dlq`), move on.
- Transient errors (DB blip, rates API 5xx). Three in-process retries with
  exponential backoff via tenacity. If those don't clear it, *don't ACK*. The
  message stays in the PEL and Redis will redeliver it. Each delivery bumps
  `times_delivered` in `XPENDING`; once that exceeds `MAX_DELIVERY_ATTEMPTS`
  the worker gives up and pushes it to the DLQ so the main stream isn't stuck
  on one poisonous message.
- Worker crashes hard. Another consumer in the group claims any messages
  idle for longer than `RECLAIM_IDLE_MS` via `XAUTOCLAIM`. This also runs on
  worker startup, so a restart drains anything the previous incarnation left
  behind.

The currency client also keeps the last good rate table in memory for 60s
and falls back to it if a fresh fetch fails. That means a short upstream
outage degrades to "slightly stale rates" instead of "everything blocks."

## Trade-off

The rate cache is per-worker, in-process. Simple, fast, and survives a
short upstream outage without coordination, but it means two workers might
apply rates that are up to 60s apart on events processed at the same wall
time. For consumer payments that's fine. If I needed bit-exact rates across
the fleet I'd put the cache in Redis with a single fetcher behind a lock,
or stamp each event with the rate version when it was ingested and consume
that with the event.

## At 10x load (1k sustained, 10k burst)

In rough order of value:

1. Batch the DB writes. Right now it's one INSERT per event. Buffer ~100
   events per worker tick and do one `INSERT ... VALUES (...), (...) ON
   CONFLICT DO NOTHING`. Biggest single win, easy.
2. Move the rate cache into Redis. With many workers, the per-worker cache
   stops being a noticeable reduction in upstream traffic.
3. Scale workers horizontally. The consumer group already distributes work;
   just give each replica a distinct `CONSUMER_NAME`.
4. Cap the stream with `MAXLEN ~` so memory is bounded, and start scraping
   `queue_pending_messages` as an autoscale signal.
5. Around 20k/sec sustained I'd swap Redis Streams for Kafka. Partition on
   `user_id` so per-user ordering survives, and the consumer code barely
   changes.
6. Partition `transactions` by month for the read side, and consider a
   denormalised `user_totals` row updated in the consumer so
   `/users/.../summary` stops touching the full table.
7. Add OTel tracing across producer -> consumer -> DB; right now the only
   observability is counters and a histogram.

## Layout

```
app/
  api.py        FastAPI app: ingest, query endpoints, /metrics
  consumer.py   Worker (python -m app.consumer)
  queue.py      Redis Streams wrapper
  currency.py   Rate fetch + retry + cache
  database.py   SQLAlchemy async engine
  models.py     ORM + Pydantic schemas
  metrics.py    Prometheus counters/gauges
  config.py     Settings (env vars)
services/currency/   Mock external rates API used in compose
tests/
  test_dedup.py
  test_currency.py
```

Config is all env vars; defaults are in `app/config.py` and a copyable list
is in `.env.example`. The ones you actually tend to touch:
`MAX_DELIVERY_ATTEMPTS`, `RECLAIM_IDLE_MS`, `CONSUMER_NAME` (per-replica),
`CURRENCY_API_URL`.
