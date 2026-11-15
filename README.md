# Unified Conversations Inbox: Backend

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

Agent routes need `Authorization: Bearer <jwt>` (`npm run token -- loc_1`); webhooks need none. `requests.http` has every endpoint ready to send. Settings are in `.env.example`.

| Required test | Where |
|---|---|
| Duplicate webhook stored once | `test/inbound.test.ts` `[W1]`: sent twice, and 10 copies in parallel |
| Out-of-order statuses end correct | `test/status.test.ts` `[W2]`: all 6 orderings, and in parallel |
| 50 parallel inbound → `unreadCount = 50` | `test/inbound.test.ts` `[W3]` |
| Pagination correct with inserts between pages | `test/inbox.test.ts` `[W4]`: conversations and messages |

Optional load test on 2M messages: `npm run sim:backfill`, `npm run sim:server`, then `npm run sim:run -- --rate 500 --duration 120`. Result: ~600 req/s at p95 7 ms with every correctness check passing. One process tops out around 2,000 req/s, then sheds load with `503`.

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
