# Unified Conversations Inbox: Backend

A backend for a unified inbox. Every SMS, WhatsApp and email message from a contact lands in **one conversation per contact per location**, and connected agents get updates in realtime.

**Stack:** Node.js 22 + TypeScript, Fastify, PostgreSQL 18 (raw SQL via `postgres.js`), Redis (BullMQ for send retries, Socket.IO Redis adapter for multi-instance realtime), Vitest.

---

## Run it

Requires Node ≥ 22.9 and Docker.

```bash
docker compose up -d --wait     # Postgres :5432, Redis :6380
npm install
npm run migrate                 # apply migrations/*.sql
npm run seed                    # optional: 2 locations, 24 contacts, 240 messages; prints agent tokens
npm run dev                     # http://localhost:3000 (send worker runs in-process)
```

```bash
npm test                        # 51 tests; creates and migrates its own inbox_test database
npm run token -- loc_1 agent_1  # mint an agent JWT
npm run typecheck
```

Configuration is via env vars (see `.env.example`): `PROVIDER_FAILURE_RATE` (default `0.2`), `SEND_ATTEMPTS` (`3`), `SEND_BACKOFF_MS` (`1000`, exponential), `DEFAULT_COUNTRY` for phone parsing (`IN`), `JWT_SECRET`, `SEND_CONCURRENCY` (`10`), `DB_POOL_MAX` (`10`), load-shedding thresholds `MAX_EVENT_LOOP_UTILIZATION` (`0.9`) and `MAX_EVENT_LOOP_DELAY_MS` (`1000`). The simulation-only mock settings (`MOCK_CALLBACK_URL`, `MOCK_LATENCY_MS`) are in `sim.env`.

`requests.http` has every endpoint ready to click through.

---

## API

Webhooks are provider-facing and need no auth. Agent routes need `Authorization: Bearer <jwt>`; the token carries `agentId` and `locationId`.

| Method | Path | Notes |
|---|---|---|
| POST | `/webhooks/inbound` | Idempotent on `providerMessageId`. Returns `200 { duplicate, messageId, conversationId }`. |
| POST | `/webhooks/status` | Returns `200 { result: applied \| ignored \| buffered }` (always 2xx, so providers don't retry forever). |
| POST | `/conversations/:id/messages` | `{ channel, body }` returns `202` with the message (`status: queued`). `422` if the contact has no address for that channel. |
| GET | `/locations/:locationId/conversations` | `?status=open\|closed&assignedTo=&limit=&cursor=`. Newest activity first. Includes `contact`. |
| GET | `/conversations/:id/messages` | Chronological order. Default is the latest page. `?before=<cursor>` returns older messages, `?after=<cursor>` newer ones. |
| POST | `/conversations/:id/read` | Resets `unreadCount` to 0. |
| PATCH | `/conversations/:id` | `{ assignedTo?: string \| null, status?: 'open' \| 'closed' }` |
| PATCH | `/contacts/:id` | `{ name?, phone?, email? }`. Links e.g. an email to a phone contact. `409` if another contact already has it. |
| GET | `/locations/:locationId/messages/search?q=` | Bonus. Postgres full-text search with `websearch` syntax, keyset-paginated. |
| GET | `/health`, `/ready` | Liveness, and readiness (pings Postgres and Redis). |

List responses are `{ data, nextCursor }`, where `nextCursor: null` means you've reached the end. Errors are `{ error }`, with `issues` on validation failures. A resource in another location returns **404, not 403**, so its existence isn't leaked.

**Realtime:** connect with Socket.IO, using `io(url, { auth: { token } })`. Events are `message.created`, `message.status_updated` and `conversation.updated`. Bonus: emit `typing { conversationId, isTyping }` and the other agents of the same location receive `typing { conversationId, isTyping, agentId }`.

---

## Data model

```
Location (tenant; an opaque string id, no table)
 └─ Contact          phone and/or email, each unique per location
     └─ Conversation  exactly one per (location, contact)
         └─ Message    each message has its own channel: sms | whatsapp | email
```

SMS and WhatsApp from the same number reach the same contact, since phones are normalized to E.164. An email joins that conversation when the email belongs to the same contact, for example after `PATCH /contacts/:id`. An unknown email creates a new contact, because the system never guesses who it belongs to.

| Table | Key columns | Constraints and indexes | Why |
|---|---|---|---|
| `contacts` | `location_id, phone, email, name` | `UNIQUE (location_id, phone) WHERE phone IS NOT NULL`, same for `email`; `CHECK (phone OR email)` | Race-safe find-or-create by identity, scoped per tenant |
| `conversations` | `status, assigned_to, unread_count, last_message_at, last_message_preview` | `UNIQUE (location_id, contact_id)` | One conversation per contact per location, enforced by the DB |
| | | `(location_id, last_message_at DESC, id DESC)` | Inbox keyset pagination |
| | | `(location_id, status, last_message_at DESC, id DESC)` | `?status=` filter |
| | | `(location_id, assigned_to, last_message_at DESC, id DESC)` | `?assignedTo=` filter |
| `messages` | `direction, channel, body, status, provider_message_id, sent_at, attempts, last_error` | `UNIQUE (provider_message_id) WHERE NOT NULL` | Webhook idempotency, and status callback lookup |
| | | `(conversation_id, sent_at, id)` | Thread pagination in both directions |
| | | GIN `(location_id, search)` via `btree_gin` | Search touches only the agent's own location |
| `pending_status_events` | `provider_message_id, status, occurred_at` | `PK (provider_message_id, status)` | Status callbacks that arrived before we knew the id |

`status_rank()` is an immutable SQL function: `queued 0 < sent 1 < delivered 2 < read 3 < failed 4`.

IDs are UUIDv7: time-ordered (index friendly), not guessable, and shard friendly. `sent_at` and `last_message_at` are `timestamptz(3)`, i.e. millisecond precision; see *Pagination* for why.

**Query plans on 50k conversations and 1M messages** (`EXPLAIN ANALYZE`):

| Query | Plan | Time |
|---|---|---|
| Inbox page 2 (cursor) | Index Scan `conversations_inbox` | 0.26 ms |
| Inbox `?status=open` | Index Scan `conversations_inbox_status` | 0.16 ms |
| Inbox `?assignedTo=` | Index Scan `conversations_inbox_assignee` | 0.23 ms |
| Thread, latest page | Index `messages_thread` | 0.48 ms |
| Status callback lookup | Index Scan `messages_provider_id` | 0.11 ms |
| Search one word in one location (5k hits) | Bitmap Index Scan `messages_search` | 15 ms |

---

## How the hard parts work

### Idempotency (duplicate webhooks)
Inbound processing is one transaction:
1. Upsert the contact with `INSERT … ON CONFLICT (location_id, phone|email) DO UPDATE … RETURNING id`. The no-op `DO UPDATE` is deliberate, because `DO NOTHING` returns no row on conflict.
2. Upsert the conversation in the same way.
3. Insert the message with `ON CONFLICT (provider_message_id) DO NOTHING RETURNING *`.
4. **No row returned means it's a duplicate.** The transaction commits without touching the conversation or emitting events. It responds `200 { duplicate: true }` with the original ids.

The unique index is the single source of truth, so this holds under parallel duplicates too. Postgres makes the second insert wait for the first transaction to commit. There's no read-then-write anywhere.

*Tests:* sequential duplicate; 10 identical webhooks in parallel give 1 message and `unreadCount` 1.

### Unread counts under concurrency
Only when the message was actually inserted, the same transaction runs:
```sql
UPDATE conversations SET unread_count = unread_count + 1, status = 'open',
  last_message_preview = CASE WHEN $sentAt >= last_message_at THEN $preview ELSE last_message_preview END,
  last_message_at = GREATEST(last_message_at, $sentAt) …
```
The row lock serializes the increments, so none are lost. A late message with an older `sentAt` still counts as unread but doesn't overwrite the preview. Inbound messages reopen closed conversations. Outbound messages update the preview but not the unread count.

*Tests:* 50 parallel inbound messages from a brand-new number give 1 contact, 1 conversation and `unreadCount = 50`.

### Out-of-order status callbacks
```sql
UPDATE messages SET status = $new
WHERE provider_message_id = $pid AND status_rank(status) < status_rank($new)
```
A stale callback (e.g. `sent` after `delivered`) matches 0 rows. `failed` ranks highest, so it can happen "at any point" and is terminal. The worker's own `sent` update uses the same rule, so a fast `delivered` callback is never downgraded.

**Callback before the message is saved.** The worker learns the `providerMessageId` only after the provider accepts the message, so a callback can win that race:
- If the id is unknown, the callback is stored in `pending_status_events` and still gets `200`.
- When the worker attaches the id, the same statement applies the highest of `sent` and anything buffered, then deletes the buffer.
- Both paths take `pg_advisory_xact_lock(hashtext(providerMessageId))`. Without it, a callback could check "message not found" just before the worker's transaction commits, and the worker could check "nothing buffered" just before the callback's insert commits, losing the callback.

*Tests:* every ordering of `sent/delivered/read` ends at `read`; parallel out-of-order callbacks; `failed` is terminal; callback-before-save is buffered then applied; a 20× concurrent race between callback and attach. With the lock removed, that race test fails 5 out of 5 times.

### Outbound send and retries
`POST …/messages` saves the message as `queued` and updates the conversation in one transaction. It then enqueues a BullMQ job (`jobId = messageId`, so enqueueing is idempotent) with `attempts: 3` and exponential backoff. The worker:
- calls the mock provider, which fails randomly 20% of the time
- on success, attaches the `providerMessageId` and moves the status to `sent`
- on a failed attempt, records `last_error` and rethrows so BullMQ retries
- on the last attempt, marks the message `failed`

*Tests:* success; always failing gives `failed` after exactly 3 attempts; failing twice then succeeding gives `sent` with 3 attempts; the measured failure rate is about 20% over 5,000 calls.

### Pagination (no duplicates, no skips)
Both lists use keyset pagination: no offsets, and nothing stored on the server.
- The cursor is opaque base64url of the last row's sort key `(timestamp, id)`.
- The next page is `WHERE (ts, id) < (cursor.ts, cursor.id)`.
- `id` breaks ties, so rows sharing a timestamp are never skipped.

New rows always sort *before* the cursor (they're newer), so they can't shift later pages. A conversation that gets a new message jumps above the cursor: it's never returned twice, and the agent sees it move via `conversation.updated`.

**Precision pitfall (found and fixed):** Postgres timestamps have microsecond precision, but a JavaScript `Date` only has milliseconds. Outbound messages use `now()`, so a cursor built from a `Date` was slightly *earlier* than the stored row. Paging back then skipped rows in the same millisecond. The fix is to store `timestamptz(3)` so cursors round-trip exactly. A regression test returns 6 of 13 rows without the fix and 13 of 13 with it.

*Tests:* conversations and messages with inserts between page requests (the union of pages equals the original set exactly); a conversation reordering mid-pagination; 15 messages with identical timestamps; `after=` catch-up.

### Realtime and location isolation
- Socket.IO with `@socket.io/redis-adapter`: an event emitted on any instance reaches the sockets on every instance.
- On connect, the JWT is verified and the socket joins `location:<locationId>` **taken from the token**, never from client input.
- Events are emitted after the transaction commits.
- Over REST, every agent query is filtered by `location_id = token.locationId`. Search is also location-scoped.

*Tests:* a `loc_2` agent receives nothing from `loc_1`; forged tokens are rejected; typing indicators reach colleagues only; **cross-instance fan-out** (a client on instance A receives an event emitted by instance B); a `loc_2` agent gets 404 on every `loc_1` endpoint.

### Adding a channel
`src/channels.ts` is the only code that knows about specific channels:
```ts
sms:      { identity: 'phone', normalize: normalizePhone },
whatsapp: { identity: 'phone', normalize: normalizePhone },
email:    { identity: 'email', normalize: normalizeEmail },
```
Webhook validation, contact matching, outbound address lookup and the worker all go through it. There's no DB `CHECK` on `messages.channel`.
- **RCS** (uses phone) takes one line: `rcs: { identity: 'phone', normalize: normalizePhone }`.
- **Instagram** (new identity type) takes one line plus a migration: `ALTER TABLE contacts ADD COLUMN instagram text` and a partial unique index on `(location_id, instagram)`.

---

## Load simulation

Proves the concurrency guarantees hold under sustained traffic on production-sized data, not just in unit tests.

```bash
npm run sim:backfill                                # recreate inbox_sim: 100k contacts, 2M messages (~40s)
npm run sim:server                                  # build + start the server against inbox_sim (sim.env)
npm run sim:run -- --rate 500 --duration 120        # fixed rate, in another terminal
npm run sim:run -- --rate 500 --ramp                # x1.5 every 20s until p95 > 250ms or errors > 1%
```

`sim.env` points everything at a separate database (`inbox_sim`) and Redis db, so dev data and tests are untouched. It also switches the mock provider into push mode: after accepting a send it calls `/webhooks/status` itself with `sent → delivered → read` (or `→ failed`), each after a random delay, so callbacks arrive out of order, ~10% twice, and some before the provider's API response (100 ms simulated latency), i.e. before the id is saved. Which statuses a message gets is derived from its `providerMessageId` (`callbackPlan()`), so the simulator knows each message's correct final status.

The simulator (`scripts/simulate.ts`) plays every outside party against the real server:

- **Customers:** inbound webhooks on all channels; 10% re-delivered (half concurrently); 30% burst into 50 "hot" conversations to contend on unread counts; new phone numbers that send 5 messages at once (contact-creation race); 5% arrive late with an older `sentAt`.
- **Agents:** replies, inbox paging with filters, threads, read, assign/close, and cross-location reads that must 404.
- **Agent screens:** Socket.IO clients per location that check every event belongs to their location.

It prints a live line every second (throughput, p50/p95/p99, errors, send-queue depth, buffered early callbacks, socket events/s). After the run it drains (in-flight requests, provider retries for unacknowledged webhooks, the send queue, delayed callbacks) and checks its own record of what it sent against the database. The report is saved to `sim-results/*.json`.

**Results** (MacBook, 8 cores, one server process, Postgres in Docker, 2M messages / 1 GB):

| Run | Requests | Throughput | p50 / p95 / p99 | Shed (503) |
|---|---|---|---|---|
| Fixed 500 ops/s, 120s | 71,066 | 592 req/s | 3.0 / 6.9 / 11 ms | 0 |
| Ramp step 750 ops/s, 20s | 17,695 | 885 req/s | 3.6 / 8.6 / 15 ms | 0 |
| Ramp step 1,125 ops/s, 20s | 26,542 | 1,327 req/s | 5.2 / 14 / 133 ms | 0 |
| Ramp step 1,688 ops/s, 20s | 39,546 | 1,977 req/s | 7.8 / 76 / 144 ms | 34% |
| Overload 2,500 ops/s, 20s | 75,844 | 3,791 req/s | 51 / 538 / 768 ms | 26,374 |

(One "op" is one customer or agent action; a new customer's burst is 5 requests, so req/s > ops/s.)

All checks passed in every run, including overload:

| Check (fixed run) | Result |
|---|---|
| Duplicates stored once | 46,790 unique + 4,731 duplicate deliveries → 46,790 rows |
| Unread exact under contention | 50 hot conversations, 12,554 parallel inbound, 0 wrong |
| New customers | 1,250 numbers × 5 simultaneous messages → 1 contact, 1 conversation, exact unread each |
| Final status correct | 6,109 outbound, all at their expected final status (3,334 read, 2,424 delivered, 351 failed) |
| Retries | 1,239 needed a retry; 44 exhausted 3 attempts and were marked `failed` |
| Early callbacks | 1,900 arrived before the id was saved, all applied, 0 left in the buffer |
| Location isolation | 243,086 socket events and 1,247 cross-location probes, 0 leaks |
| Server errors | 0 |

Realtime: webhook → agent screen p50 3.1 ms, p95 7.4 ms. Quiet latency at full size: inbox page 1.3 ms, latest page of a 6,332-message thread 0.8 ms, search for a common word (matches 1 in 8 messages) 50–70 ms.

**What the simulation found (and what changed because of it):**

1. **No load shedding.** Past ~2,000 req/s the server accepted everything and every request waited ~2 s (p99 3.9 s). Now `@fastify/under-pressure` answers `503` + `Retry-After` when the process is saturated: under 2,500 ops/s p95 dropped from 2.2 s to 0.54 s, and the shed webhooks were re-delivered by the provider and stored exactly once. The signal is **event-loop utilization** (busy share of the last second, threshold 0.9), not event-loop delay: under overload requests queue in the OS socket backlog and delay stays ~1 ms, so a delay threshold never fired. Utilization measured ~0.35 at 500 ops/s, ~0.63 at 1,000, ~0.9 at saturation. Shedding oscillates second to second (shedding makes the process idle again), which is acceptable for a simple guard.
2. **Postgres checkpoint stall.** With Postgres defaults (128 MB buffers, 1 GB WAL) sustained writes forced a checkpoint every ~10 s; one took 91 s on Docker's disk and stalled every query for ~40 s. `docker-compose.yml` now sets `shared_buffers=512MB`, `max_wal_size=4GB`, `checkpoint_timeout=15min`; the stall is gone.
3. **Simulator bugs, not app bugs**, each traced to the row: a "status not final" was a `read` callback the mock gave up on after 15 s of 503s (mock now retries ~40 s, and the check reports *ahead* vs *behind*); a "wrong unread" was a random "new" phone number that already existed from an earlier run (the app was right; numbers are now sequential); `ECONNREFUSED` errors came from `localhost` resolving to IPv6 first (the sim now uses `127.0.0.1`).

**Where the ceiling is and why:** ~2,000 req/s for one Node process. At that point the server process sits near 100% of one core, while Postgres uses ~2 of 8 cores with most connections idle. Beyond it, connections also overflow the OS accept queue (macOS `somaxconn` = 128) before Node sees them. The fix is horizontal: more API instances behind a load balancer and the worker in its own process, which the design supports (stateless API, Redis adapter, BullMQ). The simulator itself was near its own CPU limit too, so the ceiling is approximate.

---

## Assumptions

| Topic | Assumption |
|---|---|
| Location | A tenant (business or branch). An opaque string; no locations table. |
| Contact identity | A contact has a phone and/or email (one of each). Unknown identities create new contacts. Cross-identity linking is explicit (`PATCH /contacts/:id`), and merging existing contacts is out of scope. |
| Phone parsing | libphonenumber-js to E.164. Numbers without `+` use `DEFAULT_COUNTRY`. A `whatsapp:` prefix is stripped. Invalid numbers return `400`. |
| `providerMessageId` | Globally unique. The status callback has no channel field, so lookup is by id alone. |
| `to` (inbound) | The business's address. Validated but not stored, since `locationId` already identifies the tenant. |
| Retries | "Up to 3 attempts" means 3 attempts in total. Exponential backoff (1 s, 2 s). |
| `failed` | Can follow any status and is terminal. A later `delivered` won't revive it. |
| `sent` | The provider accepted the message (we have a `providerMessageId`). |
| Inbound status | `NULL`. Status callbacks for inbound ids are ignored. |
| Message order | By `sent_at` (provider time for inbound, creation time for outbound), then `id`. This keeps threads correct when webhooks are retried or delayed. |
| Unread and outbound | Replies don't change `unreadCount` and don't reopen closed conversations. Only inbound messages reopen. |
| Auth | Not specified, but isolation is graded, so I added minimal HS256 JWTs with `agentId` + `locationId` claims. No login or users table. `assignedTo` is a free-form agent id. |
| Webhook security | Unauthenticated, since providers are mocked. Production would verify provider HMAC signatures. |
| Preview | First 120 characters. Text only (no attachments). Outbound body max 4,096 characters. |

## Trade-offs

- **Postgres over MongoDB.** Idempotency, exact counters, monotonic status and stable pagination are each a single SQL statement guarded by a constraint. MongoDB's native sharding matters only far beyond this scope (see the scale note).
- **Raw SQL, no ORM.** The core logic is `ON CONFLICT`, `GREATEST`, keyset row comparisons and advisory locks, which ORMs either hide or can't express.
- **The worker runs in-process** for easy review. `startSendWorker()` can run in its own process unchanged.
- **Events are emitted after commit but without an outbox.** A crash between commit and emit loses that push, which is at-most-once delivery. Clients should refetch on reconnect. With more time, I'd use a transactional outbox.
- **Enqueue happens after commit.** If Redis is down at that moment, the message stays `queued`. A sweeper that re-enqueues stale `queued` messages (or an outbox) would fix this.
- **A crash between "provider accepted" and "id saved"** would make the retry send a second time. Real providers accept an idempotency key (our `messageId`), which removes this.
- **Phone and email columns instead of an identities table.** It's simpler, and a new identity type costs one migration. A `contact_identities` table would allow several phones per contact.

## With more time

Transactional outbox for events and jobs · sweeper for stuck `queued` messages and old `pending_status_events` · contact merge (moving conversations) · provider idempotency keys and HMAC webhook verification · real auth/RBAC · rate limiting · metrics and tracing (OpenTelemetry) · attachments · partitioning `messages`.

---

## Design note: 10,000 inbound messages per second, and multiple instances

**Ingest.** Webhook pods are stateless. They validate the payload, publish it to **Kafka** (or Redis Streams) and return `200`. The partition key is `locationId + normalized sender`, which:
- keeps each conversation's messages ordered
- sends all writes for one conversation to one consumer, so there's no lock contention on the same row

**Write path.** Consumers write in micro-batches:
- one multi-row `INSERT … ON CONFLICT DO NOTHING` for the messages
- one `UPDATE conversations SET unread_count = unread_count + n` per conversation per batch

10k msgs/s becomes a few hundred statements per second, and the hot-row lock problem goes away. Dedupe stays in the database's unique index (source of truth). An optional Redis `SET NX` with a short TTL can absorb retry storms before they reach Postgres.

**Storage.**
- PgBouncer in transaction mode.
- `messages` partitioned (by month or by hash of `location_id`).
- Read replicas for inbox reads.
- Beyond one primary, shard by `location_id` (Citus or app-level routing).

**One catch with sharding:** a unique index must include the shard key. The status callback only carries `providerMessageId`, so it needs a small lookup table from `providerMessageId` to `location_id`, sharded by `providerMessageId`. Alternatively, use our own message id as the provider idempotency key so it comes back in callbacks.

Search moves to OpenSearch via CDC once Postgres full-text search becomes the bottleneck. At tens of billions of messages, the message store can move to a wide-column database (Scylla/Cassandra) partitioned by `(conversation_id, time bucket)`, with contacts and conversations staying in Postgres.

**Realtime across instances.**
- Socket.IO with the Redis adapter, as already built and tested across two instances.
- At higher fan-out, NATS or Redis Streams with per-location subjects.
- Events come from a transactional outbox (or logical replication / Debezium), so nothing is pushed for rolled-back writes and nothing is lost on a crash.
- The load balancer uses WebSocket-only transport, or sticky sessions if long-polling is allowed.
- Realtime is a hint and REST is the source of truth: on reconnect, clients catch up with `after=<lastCursor>`.

---

## Layout

```
src/
  app.ts          Fastify app: error mapping, JSON parser, route registration, realtime
  server.ts       listen + in-process send worker + graceful shutdown
  channels.ts     channel registry (the only channel-specific code)
  auth.ts         JWT sign/verify, requireAgent hook
  realtime.ts     Socket.IO + Redis adapter, location rooms, typing
  db.ts redis.ts config.ts errors.ts migrate.ts types.ts
  lib/            normalize.ts (phone/email), cursor.ts (keyset cursor)
  providers/      mock.ts (fails ~20%; optional push-mode status callbacks for the simulation)
  modules/        inbound, status, outbound (+ worker), conversations, contacts, search
migrations/       001_init.sql
scripts/          migrate, seed, token, backfill + simulate (load simulation)
test/             one file per area, against real Postgres + Redis
```
