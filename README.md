# Unified Conversations Inbox: Backend

[![Tests](https://github.com/vedant-kokate/Unified-Conversations-Inbox/actions/workflows/test.yml/badge.svg)](https://github.com/vedant-kokate/Unified-Conversations-Inbox/actions/workflows/test.yml)

Node.js 22 + TypeScript, Fastify, PostgreSQL 18 (raw SQL via `postgres.js`), Redis (BullMQ for send retries, Socket.IO adapter for realtime), Vitest.

## Run the service and the tests

```bash
docker compose up -d --wait   # Postgres :5432, Redis :6380
npm install
npm run migrate
npm run seed                  # optional demo data; prints agent tokens
npm run dev                   # http://localhost:3000
npm test                      # 51 tests against real Postgres + Redis (uses its own inbox_test DB)
```

GitHub Actions runs the typecheck and all 51 tests on every push and pull request. CI uses the same Postgres 18 and Redis 7 images as `docker-compose.yml`, as service containers (`.github/workflows/test.yml`).

Agent routes need `Authorization: Bearer <jwt>` (`npm run token -- loc_1`); webhooks need none. `requests.http` has every endpoint ready to send. Settings are in `.env.example`.

| Required test | Where |
|---|---|
| Duplicate webhook stored once | `test/inbound.test.ts` `[W1]`: sent twice, and 10 copies in parallel |
| Out-of-order statuses end correct | `test/status.test.ts` `[W2]`: all 6 orderings, and in parallel |
| 50 parallel inbound → `unreadCount = 50` | `test/inbound.test.ts` `[W3]` |
| Pagination correct with inserts between pages | `test/inbox.test.ts` `[W4]`: conversations and messages |

Under load, with 2M messages in the database, one process handled about 600 req/s and passed every correctness check. See [Load test](#load-test).

## Architecture

```mermaid
flowchart LR
    providers["SMS / WhatsApp / Email providers<br/>(mocked)"]
    agents["Agent screens"]

    subgraph api["API process (Fastify)"]
        webhooks["Webhook routes<br/>/webhooks/inbound, /webhooks/status"]
        agentApi["Agent routes, JWT-scoped to a location<br/>conversations, contacts, send, search"]
        worker["BullMQ send worker<br/>3 attempts with backoff"]
        realtime["Socket.IO server<br/>room location:&lt;id&gt;"]
    end

    pg[("PostgreSQL 18<br/>contacts, conversations, messages,<br/>pending_status_events")]
    redis[("Redis<br/>send queue + Socket.IO adapter")]

    providers -->|"inbound messages, status callbacks"| webhooks
    agents -->|"REST + Bearer JWT"| agentApi
    webhooks --> pg
    agentApi --> pg
    agentApi -->|"enqueue send"| redis
    redis --> worker
    worker -->|"send"| providers
    worker -->|"save provider id, status"| pg
    webhooks -.->|"events after commit"| realtime
    agentApi -.->|"events after commit"| realtime
    realtime <-->|"pub/sub across instances"| redis
    realtime -->|"message.created, message.status_updated,<br/>conversation.updated"| agents
```

Every guarantee lives in Postgres: unique constraints, `ON CONFLICT`, conditional `UPDATE`s and advisory locks. Redis carries the two things that have to work across processes: the retry queue for outbound sends, and real-time fan-out to agents connected to any instance. In this version the send worker runs inside the API process.

## Data model and indexes

```
Contact          phone and/or email, each unique per location
 └─ Conversation  exactly one per (location, contact)
     └─ Message    own channel: sms | whatsapp | email
```

| Table | Key constraint / index | Purpose |
|---|---|---|
| `contacts` | `UNIQUE (location_id, phone)` and `(location_id, email)`, partial | Race-safe find-or-create per location |
| `conversations` | `UNIQUE (location_id, contact_id)` | One conversation per contact |
| | `(location_id, last_message_at DESC, id DESC)`, plus variants with `status` and `assigned_to` | Inbox list, filters, cursor pagination |
| `messages` | `UNIQUE (provider_message_id)` | Webhook idempotency, status lookup |
| | `(conversation_id, sent_at, id)` | Thread pagination |
| | GIN `(location_id, search)` | Search (bonus) |
| `pending_status_events` | `PK (provider_message_id, status)` | Callbacks that arrived before the message was saved |

Phones are normalized to E.164, so SMS and WhatsApp from one number share a conversation. An email joins it once it's on the same contact (`PATCH /contacts/:id`). Channels live in a registry (`src/channels.ts`), so adding one is one entry. Every hot query uses its index (0.1–0.5 ms on 1M messages).

## How it works

**Idempotency.** Inbound runs in one transaction: upsert the contact, upsert the conversation, then `INSERT message … ON CONFLICT (provider_message_id) DO NOTHING`. If no row comes back, it's a duplicate: nothing else changes, and the reply is `200 { duplicate: true }`. The unique index decides, so parallel duplicates are safe too.

**Unread counts.** Only when the message was actually inserted, the same transaction runs `UPDATE conversations SET unread_count = unread_count + 1, …`. The row lock serializes concurrent increments, so none are lost. It also reopens closed conversations and keeps the newest preview (`GREATEST(last_message_at, sentAt)`).

**Out-of-order statuses.** `UPDATE messages SET status = $new WHERE provider_message_id = $id AND status_rank(status) < status_rank($new)`. A stale callback matches nothing, so status never moves backwards. `failed` ranks highest, so it's terminal. If a callback arrives before the message has its provider id, it's buffered in `pending_status_events` and applied when the worker saves the id. An advisory lock on the id makes those two steps safe to run concurrently.

**Real-time.** Socket.IO with the Redis adapter, so events reach agents on any server instance. On connect the JWT is verified and the socket joins `location:<id>` **from the token**, never from client input. Events (`message.created`, `message.status_updated`, `conversation.updated`) are emitted after commit. REST queries are always filtered by the token's location; another location's data returns 404.

## Load test

`scripts/simulate.ts` plays every side of the system at once:
- customers sending inbound webhooks, including duplicates and bursts on a few busy conversations
- agents sending replies, marking conversations read and paging through the inbox
- 10 agent screens connected by socket
- the mock provider posting status callbacks with random delays

When the traffic stops, it checks the database against everything it sent.

The results below are from one server process with Postgres and Redis in Docker, on an Apple M2 laptop that was also running other services. The database held 2.05M messages, 100k contacts and 5 locations (about 1 GB). Each run has three steps:

```bash
npm run sim:backfill                                  # recreates inbox_sim with 2M messages (~100 s)
npm run sim:server                                    # builds and starts the API on the sim database
npm run sim:run -- --rate 500 --duration 120          # fixed rate; or: --rate 200 --ramp
```

**Fixed rate: 500 operations per second for 2 minutes.** That came to 71,174 requests, an average of 593 req/s, with 0 errors.

| Operation | Requests | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: |
| Inbound webhook | 51,893 | 3.9 ms | 15.6 ms | 162 ms |
| Send reply | 5,981 | 3.8 ms | 11.5 ms | 175 ms |
| Inbox page | 4,158 | 1.4 ms | 4.2 ms | 181 ms |
| Thread | 3,656 | 1.7 ms | 5.9 ms | 314 ms |
| **All** | **71,174** | **3.6 ms** | **13.7 ms** | **170 ms** |

The 10 agent screens received 243,270 real-time events. The time from a webhook arriving to its event reaching a screen was 3.8 ms at p50 and 15.1 ms at p95.

**Ramp: the rate is multiplied by 1.5 every 20 seconds until the server degrades.** The simulator stops a run when p95 latency goes above 250 ms or errors go above 1%.

| Target ops/s | Achieved req/s | p95 | Errors |
| ---: | ---: | ---: | ---: |
| 200 | 238 | 8.4 ms | 0% |
| 300 | 359 | 7.3 ms | 0% |
| 450 | 533 | 21 ms | 0% |
| 675 | 800 | 12.6 ms | 0% |
| 1,013 | 1,192 | 64.6 ms | 14.8%, all `503` load shedding |

The process handled 800 req/s without errors. Above that it rejected the excess with `503` and `Retry-After` straight away, instead of letting requests queue up. There were no 5xx errors other than those deliberate 503s.

**Query latency at full size, with no other traffic:**

| Query | p50 | p95 |
| --- | ---: | ---: |
| Inbox, first page | 1.3 ms | 1.7 ms |
| Inbox, `status=open` | 1.1 ms | 1.2 ms |
| Latest page of a 6,374-message thread | 0.8 ms | 1.1 ms |
| Search "invoice" | 54 ms | 61 ms |

**Correctness checks.** Both runs passed all 8 checks:

| Check | Fixed-rate run |
| --- | --- |
| Duplicate webhooks stored once | 4,817 duplicate deliveries, 0 extra rows |
| Exact unread counts under contention | 50 busy conversations took 12,495 parallel inbound messages, 0 wrong counts |
| One contact and one conversation per new customer | 0 wrong |
| Status never goes backwards, and no callback is lost | 5,981 sends, 0 wrong |
| Failed sends retried up to the limit | Passed |
| Early callbacks all applied | 1,797 buffered, 0 left over |
| No data leaks between locations | 0 events or API responses reached the wrong location |
| No unexpected server errors | Passed |

## Trade-offs

- **Postgres over MongoDB:** each guarantee is one SQL statement backed by a constraint.
- **Raw SQL, no ORM:** `ON CONFLICT`, row comparisons and advisory locks are the core logic.
- **Send worker runs in the API process** for simplicity; it can run separately unchanged.
- **Events are emitted after commit, without an outbox:** a crash in between loses that push. Clients refetch on reconnect.
- **A crash between "provider accepted" and "id saved"** could resend once. Fixed by sending a provider idempotency key.
- **Phone/email columns instead of an identities table:** simpler, but one phone and one email per contact.

**With more time:** transactional outbox, a sweeper for stuck `queued` messages, contact merge, webhook signature checks, real auth, rate limiting, metrics/tracing, partitioning `messages`.

## Assumptions

- A location is a tenant id (no table). Agents authenticate with a JWT carrying `agentId` + `locationId`.
- Unknown phone/email creates a new contact; linking identities is explicit, never guessed.
- `providerMessageId` is globally unique. "Up to 3 attempts" means 3 in total.
- `failed` can follow any status and is terminal. Replies don't change unread or reopen conversations.
- Messages are ordered by `sent_at` (provider time for inbound), then `id`.

## Design note (bonus): 10k inbound/s and multiple instances

- **Ingest:** stateless webhook pods push to Kafka, partitioned by `location + sender`. Each conversation then stays ordered and is written by one consumer, so there's no row-lock contention.
- **Writes:** consumers batch: one multi-row `INSERT … ON CONFLICT DO NOTHING` and one `unread_count + n` per conversation per batch. The unique index still dedupes.
- **Storage:** PgBouncer, `messages` partitioned, read replicas for the inbox, then sharding by `location_id`. Search moves to OpenSearch.
- **Realtime across instances:** the Redis adapter (built and tested across two instances), later NATS. Events come from an outbox so none are lost, and clients catch up via REST (`after=<cursor>`) on reconnect.
