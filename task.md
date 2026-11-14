# Unified Conversations Inbox: Build Guide

> **Status (2026-11-14):** implemented, with 51 tests passing. `README.md` is the source of truth for the final design, which differs from this plan in a few places: `timestamptz(3)` for cursor columns, a `btree_gin` search index, `to` validated but not stored, and an in-process worker. Remaining: push to GitHub.

> Source: `Unified Conversations Inbox.pdf` (SDE-2 take-home).
> Goal: a production-grade, horizontally scalable **backend** that merges SMS, WhatsApp and Email into one conversation thread per contact per location, with realtime push.
> Constraints: Node.js + TypeScript. MongoDB or Postgres. Redis optional. Providers are mocked. Expected effort is 5–6h, deadline 72h.

---

## 0. Guiding Principle: Minimal Code (applies to EVERYTHING)

**Write the least code that correctly solves the problem. Every line has to earn its place.**

- **Let the database enforce correctness.** Use unique constraints, `ON CONFLICT`, atomic `UPDATE ... SET x = x + 1` and conditional `WHERE` clauses, not app-level locks or read-then-write logic.
- **Use proven libraries and don't reinvent them:** BullMQ for retries and backoff, Socket.IO's Redis adapter for multi-instance fan-out, libphonenumber-js for phone normalization.
- **No speculative abstractions.** Skip repositories-over-repositories, generic base classes, DI containers and "future-proof" interfaces. Use plain functions, one module per feature.
- **Use one layer per concern:** route (validate + respond) → service function (SQL + side effects). Add nothing else unless it removes code elsewhere.
- **Don't write dead code:** no unused endpoints, flags, config knobs or commented-out blocks.
- **Prefer SQL over JS loops** for anything set-based.
- **Write tests for the behaviour the spec asks for, and skip tests that only bump coverage.**
- Before adding a file, function or dependency, ask: *"Can I delete something instead?"*

---

## 1. Database Choice

### Postgres

| Pros | Cons |
|---|---|
| **Unique constraints + `INSERT ... ON CONFLICT`** give idempotency in one statement (dedupe `providerMessageId`, find-or-create contact/conversation) | Vertical scaling by default. Horizontal write scaling needs partitioning, Citus or app-level sharding |
| **Atomic row updates** (`unread_count = unread_count + 1`) mean 50 parallel inserts give exactly 50, with no extra work | Schema migrations need discipline on large tables |
| **Multi-statement transactions** (insert message + update conversation atomically) | Hot-row contention on a single conversation under extreme fan-in |
| **Conditional updates** (`WHERE rank(status) < rank(new)`) make monotonic status trivial | Connection count limits (needs PgBouncer at scale) |
| **Keyset pagination** on composite indexes `(last_message_at, id)` is native and fast | |
| **Built-in full-text search** (tsvector + GIN) covers the bonus search with no extra infra | |
| Advisory locks for the "callback before message saved" race | |
| Mature tooling, declarative partitioning (`messages` by time/hash), read replicas | |

### MongoDB

| Pros | Cons |
|---|---|
| Native horizontal sharding (e.g. shard by `locationId`) | Multi-document transactions are heavier and need a replica set even locally |
| Flexible schema (channel-specific payload fields) | Upsert races on find-or-create still need unique indexes, and duplicate-key retries are app code |
| Change Streams can drive realtime push | Atomic "insert message + bump conversation" needs a transaction or an eventual-consistency design |
| `$inc` is atomic for unread counts | Keyset pagination on compound sort works but is less ergonomic. Text search is weaker than PG FTS or needs Atlas Search |
| | The data is inherently relational (contact → conversation → message) |

### ✅ Preference: **Postgres 16+ (ideally 18 for native `uuidv7()`) + Redis**

The hard requirements (idempotency, exactly-once unread counting under concurrency, monotonic status, stable pagination) are all **one-statement guarantees in Postgres**, which keeps the code minimal and provably correct. Redis covers what Postgres shouldn't do: the job queue (BullMQ retries/backoff) and cross-instance pub/sub for realtime.

### Stack (final)

| Concern | Choice | Why |
|---|---|---|
| Runtime | Node 22 LTS + TypeScript (strict) | Required |
| HTTP | **Fastify** | Fast, built-in JSON-schema validation, pino logging, `inject()` for tests without a port |
| Validation | **zod** + `fastify-type-provider-zod` | One schema gives runtime validation and TS types |
| DB driver | **postgres.js** (tagged-template raw SQL) | Our queries rely on `ON CONFLICT`, `GREATEST`, advisory locks and keyset pagination. An ORM would fight us and add code |
| Migrations | Plain numbered `.sql` files + tiny runner (or `node-pg-migrate`) | Minimal |
| Queue | **BullMQ** (Redis) | `attempts` + exponential `backoff` built in |
| Realtime | **Socket.IO + `@socket.io/redis-adapter`** | Rooms per location and multi-instance fan-out for free. Bidirectional, so typing indicators work too |
| Phone normalization | **libphonenumber-js** → E.164 | Correct normalization of `"+91 98765 43210"` |
| Tests | **Vitest** + `app.inject()` + real Postgres/Redis via **docker-compose** (or Testcontainers) | Concurrency and constraint tests must hit a real DB |
| Local infra | `docker-compose.yml` (postgres, redis) | One-command setup |

---

## 2. Data Model and Indexes

> IDs: UUIDv7 (time-ordered, index friendly, safe to expose, shard friendly).

### Entity relationships

```
Location (tenant, e.g. one clinic/branch; just a string id, no table)
  └── 1:N  Contact        a person: phone and/or email, each unique per location
             └── 1:1  Conversation   exactly one per contact per location
                        └── 1:N  Message   each message carries its own channel (sms/whatsapp/email)
```
- Inbound is matched on the column the channel uses: `phone` for sms/whatsapp, `email` for email.
- If Rahul's contact has **both** `+919876543210` and `rahul@gmail.com`, then SMS, WhatsApp **and** email all land in **one conversation**. This is the real "unified" inbox behaviour (same as GHL / Intercom / Front).
- An unknown phone/email creates a new contact. The system never *guesses* that an unknown email belongs to a phone contact. Links come from seed/CRM data or `PATCH /contacts/:id` (§4).
- The same phone at `loc_1` and `loc_2` gives **two** unrelated contacts. Nothing is shared across locations.

```sql
-- contacts: the person. phone/email are identity columns, each unique per location.
-- (Alternative considered: a contact_identities table. More flexible, i.e. many phones per
--  contact and no migration for new identity types, but more code. Not needed here; noted in README.)
CREATE TABLE contacts (
  id           uuid PRIMARY KEY DEFAULT uuidv7(),
  location_id  text NOT NULL,
  name         text,
  phone        text,            -- E.164, e.g. +919876543210
  email        text,            -- lower(trim())
  created_at   timestamptz NOT NULL DEFAULT now(),
  CHECK (phone IS NOT NULL OR email IS NOT NULL)
);
CREATE UNIQUE INDEX contacts_loc_phone ON contacts (location_id, phone) WHERE phone IS NOT NULL;
CREATE UNIQUE INDEX contacts_loc_email ON contacts (location_id, email) WHERE email IS NOT NULL;

-- conversations: exactly one per (location, contact)
CREATE TABLE conversations (
  id                   uuid PRIMARY KEY DEFAULT uuidv7(),
  location_id          text NOT NULL,
  contact_id           uuid NOT NULL REFERENCES contacts(id),
  status               text NOT NULL DEFAULT 'open' CHECK (status IN ('open','closed')),
  assigned_to          text,
  unread_count         int  NOT NULL DEFAULT 0,
  last_message_at      timestamptz,
  last_message_preview text,
  created_at           timestamptz NOT NULL DEFAULT now(),
  updated_at           timestamptz NOT NULL DEFAULT now(),
  UNIQUE (location_id, contact_id)
);
-- inbox listing (keyset): base + the two filters
CREATE INDEX conv_inbox          ON conversations (location_id, last_message_at DESC, id DESC);
CREATE INDEX conv_inbox_status   ON conversations (location_id, status, last_message_at DESC, id DESC);
CREATE INDEX conv_inbox_assignee ON conversations (location_id, assigned_to, last_message_at DESC, id DESC);

-- messages
CREATE TABLE messages (
  id                  uuid PRIMARY KEY DEFAULT uuidv7(),
  conversation_id     uuid NOT NULL REFERENCES conversations(id),
  location_id         text NOT NULL,                  -- denormalized for search + realtime routing
  direction           text NOT NULL CHECK (direction IN ('inbound','outbound')),
  channel             text NOT NULL,                  -- validated against the channel registry in app code (no DB CHECK, so adding a channel needs no migration)
  body                text NOT NULL,
  status              text CHECK (status IN ('queued','sent','delivered','read','failed')), -- NULL for inbound
  provider_message_id text,
  sent_at             timestamptz NOT NULL,           -- provider time (inbound) / creation time (outbound)
  attempts            int NOT NULL DEFAULT 0,
  last_error          text,
  created_at          timestamptz NOT NULL DEFAULT now(),
  search              tsvector GENERATED ALWAYS AS (to_tsvector('simple', body)) STORED
);
CREATE UNIQUE INDEX msg_provider_id ON messages (provider_message_id) WHERE provider_message_id IS NOT NULL;
CREATE INDEX msg_thread  ON messages (conversation_id, sent_at, id);
CREATE INDEX msg_search  ON messages USING gin (search);          -- bonus
CREATE INDEX msg_loc     ON messages (location_id, sent_at DESC); -- bonus search scoping

-- status callbacks that arrived before we knew the providerMessageId
CREATE TABLE pending_status_events (
  provider_message_id text NOT NULL,
  status              text NOT NULL,
  occurred_at         timestamptz NOT NULL,
  received_at         timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (provider_message_id, status)
);
```

---

## 3. Core Algorithms (the parts reviewers will grill)

### 3.1 Inbound webhook: idempotent, race-safe, atomic (one transaction)

1. Validate the payload (zod, with `channel` enum derived from the channel registry). Look up `ch = channels[channel]`, then `col = ch.identity` (`'phone'`/`'email'`) and `value = ch.normalize(from)`.
2. **Find-or-create contact** (race-safe, always returns the id, one statement):
   `INSERT INTO contacts (location_id, ${col}) VALUES ($loc, $value) ON CONFLICT (location_id, ${col}) WHERE ${col} IS NOT NULL DO UPDATE SET ${col} = EXCLUDED.${col} RETURNING id`
   - `col` comes from the registry, never from user input (postgres.js `sql(col)` identifier).
   - Use a `DO UPDATE` no-op rather than `DO NOTHING`, because `DO NOTHING` returns no row on conflict. Parallel first messages therefore always resolve to one contact.
3. **Find-or-create conversation**, same pattern on `(location_id, contact_id)`.
4. **Insert message**: `INSERT ... ON CONFLICT (provider_message_id) DO NOTHING RETURNING id`.
   - **No row returned means duplicate.** Commit, return `200 { duplicate: true }`, and do NOT touch the conversation or emit events.
5. **Update conversation atomically** (only if the message was inserted):
   ```sql
   UPDATE conversations SET
     unread_count         = unread_count + 1,
     status               = 'open',                              -- reopen if closed
     last_message_preview = CASE WHEN last_message_at IS NULL OR $sentAt >= last_message_at
                                 THEN left($body, 120) ELSE last_message_preview END,
     last_message_at      = GREATEST(last_message_at, $sentAt),
     updated_at           = now()
   WHERE id = $conversationId RETURNING *;
   ```
6. After commit, publish realtime events `message.created` + `conversation.updated` to room `location:{locationId}`.

> Why this passes the "50 parallel → unreadCount = 50" test: the row lock taken by `UPDATE` serializes the increments, and the unique index makes dedupe exact.

### 3.2 Outbound send

1. `POST /conversations/:id/messages`: load the conversation **scoped to the caller's location** (404 otherwise). The destination is `contact[channels[channel].identity]` (e.g. reply by email only if the contact has an email). If it's null, return `422`.
2. In one transaction, insert the message with `direction='outbound', status='queued'` and update the conversation's `last_message_at`/`preview` (no unread bump).
3. Enqueue a BullMQ job `{ messageId }` with `attempts: 3, backoff: { type: 'exponential', delay: 1000 }`, `jobId = messageId` (idempotent enqueue). Return `202` with the message.
4. **Worker:** call `mockProvider.send()`, which rejects ~20% of the time (inject `random` for deterministic tests). On success it returns a `providerMessageId`.
   - On success, in one transaction: take `pg_advisory_xact_lock(hashtext(providerMessageId))`, set `provider_message_id`, apply `sent` via the monotonic update (3.3), apply the highest-rank row from `pending_status_events` for that id, then delete those rows. Emit `message.status_updated`.
   - On throw, increment `attempts` and store `last_error`. BullMQ retries.
   - On final failure (`attempts exhausted`, BullMQ `failed` event), apply `failed` and emit.
5. Mock provider also emits an async status callback (e.g. `setTimeout` → internal call to the status handler with `delivered`/`read`) to simulate real flow. This is optional but nice for the demo.

### 3.3 Status callbacks: monotonic, out-of-order safe

Rank: `queued=0, sent=1, delivered=2, read=3, failed=4` (see assumption A6).

```sql
UPDATE messages SET status = $new
WHERE provider_message_id = $pid
  AND status_rank(status) < status_rank($new)     -- never move backwards
  AND status <> 'failed'                          -- failed is terminal
RETURNING *;
```
- 1 row updated: emit `message.status_updated`.
- 0 rows: check whether the message exists. If it exists, the callback was stale or duplicate, so return `200`. If it doesn't exist (callback beat our save), take the same advisory lock, re-check, then `INSERT INTO pending_status_events ... ON CONFLICT DO NOTHING`. Return `200` (never 404, which would make providers retry forever).
- The advisory lock on `providerMessageId` in both paths closes the race between "worker attaches id" and "callback buffers event".
- Optional production hardening: a periodic sweeper that re-applies or expires old `pending_status_events` (TTL e.g. 24h).

`status_rank` is an `IMMUTABLE` SQL function, or an inline `CASE`.

### 3.4 Cursor pagination (no dupes, no skips)

- **Keyset, not offset.** The cursor is opaque base64url of the last row's sort key.
- **Conversations:** `ORDER BY last_message_at DESC, id DESC`, next page `WHERE (last_message_at, id) < ($ts, $id)`. Filters `status` and `assignedTo` are added as `AND` clauses (backed by the indexes above). `NULLS LAST` / coalesce for conversations with no messages.
- **Messages:** `ORDER BY sent_at, id`. Default returns the **latest N** (query DESC, reverse to chronological). `?before=<cursor>` gives older messages, `?after=<cursor>` gives newer. A message inserted after page 1 has a newer key, so it never shifts older pages.
- `limit` defaults to 20 with a max of 100. The response is `{ data: [...], nextCursor: string | null }`.

### 3.5 Location isolation (no data leaks, graded under Correctness)

- One Fastify `preHandler` on all agent-facing routes (REST + socket handshake) decodes the agent token, giving `req.agent = { agentId, locationId }` (see A9).
- `/locations/:locationId/...` returns **404** if `params.locationId !== req.agent.locationId`.
- **Every** `/conversations/:id...` query includes `AND location_id = $agentLocation`. A conversation from another location returns **404** (not 403), so its existence isn't leaked.
- Search is always filtered by `location_id`. Realtime rooms come from the token, never from client input.
- Webhooks are provider-facing, so they skip agent auth (HMAC signature is a production addition).

### 3.6 Channel registry (makes adding a channel a one-entry change, graded under Code quality)

```ts
// src/channels.ts: the ONLY place that knows about specific channels
export const channels = {
  sms:      { identity: 'phone', normalize: normalizePhone, provider: mockProvider('SM') },
  whatsapp: { identity: 'phone', normalize: normalizePhone, provider: mockProvider('WA') },
  email:    { identity: 'email', normalize: normalizeEmail, provider: mockProvider('EM') },
} as const satisfies Record<string, Channel>;
export type ChannelName = keyof typeof channels;
export const channelNames = Object.keys(channels) as [ChannelName, ...ChannelName[]]; // zod enum
```
- Webhook validation, contact matching, the outbound reachability check and the worker all go through `channels[name]`. There are no `if (channel === 'sms')` branches anywhere.
- **A channel that reuses an existing identity** (e.g. RCS uses phone) takes **one registry line** and nothing else.
- **A channel with a new identity type** (e.g. Instagram handle) takes one registry line plus one migration (`ALTER TABLE contacts ADD COLUMN instagram text` + partial unique index). No other code changes. Show this worked example in the README.

### 3.7 Realtime

- Socket.IO namespace `/`. On connect, authenticate (see A9) and `socket.join('location:' + locationId)`. A client can never pick another room.
- Events: `message.created`, `message.status_updated`, `conversation.updated`, plus bonus `typing` / `presence`.
- Multi-instance: `@socket.io/redis-adapter`, where every instance publishes via Redis and each delivers to its local sockets in that room.
- Emit **after commit only**. Production upgrade: a transactional outbox table + relay for at-least-once delivery.

---

## 4. API Surface

| # | Method | Endpoint | Success | Errors |
|---|---|---|---|---|
| 1 | POST | `/webhooks/inbound` | `200 { messageId, conversationId, duplicate }` | 400 invalid payload / unnormalizable phone |
| 2 | POST | `/webhooks/status` | `200` (always, even if stale or buffered) | 400 invalid payload |
| 3 | POST | `/conversations/:id/messages` | `202 { message }` (status `queued`) | 400, 404 conversation, 422 channel not reachable for contact |
| 4 | GET | `/locations/:locationId/conversations?status=&assignedTo=&limit=&cursor=` | `200 { data, nextCursor }` | 400 bad cursor/filter |
| 5 | GET | `/conversations/:id/messages?limit=&before=&after=` | `200 { data, nextCursor }` | 400, 404 |
| 6 | POST | `/conversations/:id/read` | `200 { conversation }` (`unread_count = 0`) | 404 |
| 7 | PATCH | `/conversations/:id` body `{ assignedTo?: string \| null, status?: 'open'\|'closed' }` | `200 { conversation }` + emits `conversation.updated` | 400, 404 |
| 8 | PATCH | `/contacts/:id` body `{ name?, phone?, email? }` (e.g. add an email to an existing phone contact) | `200 { contact }` (values normalized) | 400, 404, **409** phone/email already belongs to another contact (merge is out of scope) |
| 9 | GET | `/health` (liveness), `/ready` (DB + Redis ping) | `200` | 503 |
| B1 | GET | `/locations/:locationId/messages/search?q=&limit=&cursor=` (bonus) | `200 { data, nextCursor }` (`plainto_tsquery`, scoped by location) | 400 |
| WS | — | Socket.IO connection | events above | `connect_error` unauthorized |

All responses use camelCase JSON, and timestamps are ISO-8601 UTC.
Agent-facing routes (3–7, B1, WS) need `Authorization: Bearer <token>`. A missing or invalid token returns `401`. A resource in another location returns `404` (§3.5).

---

## 5. Step-by-Step Execution Plan

Tick each box as you go. **Time-box: ~6h core, then bonus.**

### Phase 1: Scaffold (≈30 min)
- [x] `git init` is done. Add `.gitignore`, `package.json`, `tsconfig.json` (strict), `.env.example`.
- [x] Install: `fastify zod fastify-type-provider-zod postgres bullmq ioredis socket.io @socket.io/redis-adapter libphonenumber-js`, dev: `typescript tsx vitest @types/node socket.io-client`.
- [x] `docker-compose.yml` with postgres + redis (with healthchecks).
- [x] `src/config.ts` (env via zod), `src/db.ts`, `src/redis.ts`, `src/app.ts` (build app, no listen), `src/server.ts` (listen + graceful shutdown on SIGTERM).
- [x] npm scripts: `dev`, `build`, `start`, `migrate`, `seed`, `test`, `worker` (or run the worker in-process, see A12).
- [x] `/health`, `/ready` endpoints.

### Phase 2: Schema (≈30 min)
- [x] `migrations/001_init.sql` with the tables, indexes and `status_rank()` function from §2.
- [x] Migration runner script. Run it against docker PG.
- [x] **Manually verify every query** in `psql` before writing code: contact upsert, conversation upsert, dedupe insert, conversation update, monotonic status update, both keyset queries with `EXPLAIN ANALYZE` (must use the indexes).

### Phase 3: Inbound webhook (≈1h)
- [x] `src/lib/normalize.ts`: phone → E.164 and email → lowercase.
- [x] `src/channels.ts`: channel registry per §3.6.
- [x] `src/auth.ts`: token decode preHandler + location guard per §3.5, plus a dev script to mint tokens.
- [x] `src/modules/webhooks/inbound.ts`: route + service per §3.1.
- [x] `src/realtime.ts`: `emit(locationId, event, payload)` helper.
- [x] Tests: duplicate stored once ✅, 50 parallel → unread 50 ✅, sms+whatsapp same phone → same conversation, **email for a contact with a linked email → same conversation**, unknown email → new contact, parallel first messages from a new number → one contact, closed conversation reopens, older `sentAt` doesn't overwrite the preview.
- [x] `PATCH /contacts/:id` + test: after adding an email, an inbound email joins the existing thread, and setting a phone/email owned by another contact gives 409.

### Phase 4: Status callbacks (≈45 min)
- [x] `src/modules/webhooks/status.ts` per §3.3, including the pending buffer + advisory lock.
- [x] Tests: `delivered` then `sent` → `delivered` ✅; `read, sent, delivered` in any permutation → `read`; `failed` then `delivered` → `failed`; callback before message exists → buffered → applied when the id is attached.

### Phase 5: Outbound + worker (≈1h)
- [x] `src/providers/mock.ts`: `send(channel, to, body) → { providerMessageId }`, failure rate configurable (default 0.2), injectable RNG.
- [x] `src/modules/messages/send.ts` (route + insert + enqueue) and `src/queue/sendWorker.ts`.
- [x] Tests (failure rate forced to 0 / 1 / "fail twice then succeed"): success → `sent` with `providerMessageId`, always-fail → `failed` after exactly 3 attempts, flaky → `sent` with attempts = 3. Use a tiny backoff in test config.

### Phase 6: Inbox APIs (≈1h)
- [x] `src/lib/cursor.ts`: encode/decode with validation.
- [x] List conversations (filters + keyset), list messages (before/after), mark read, PATCH.
- [x] Tests: pagination with inserts between pages has no dupes and no skips ✅ (seed 25 messages, fetch page 1 of 10, insert 5 new, fetch older pages, assert the union = the original 25 exactly). Same for conversations. Filters work. PATCH validation. Read resets to 0.
- [x] Tests: **location isolation over REST**. A `loc_2` agent gets 404 on every `loc_1` conversation endpoint (list, messages, read, patch, send) and can't list `/locations/loc_1/conversations`.

### Phase 7: Realtime (≈45 min)
- [x] Socket.IO attached to Fastify's server, Redis adapter, auth middleware → join the location room.
- [x] Emit on inbound, outbound create, status change, PATCH, read.
- [x] Test with `socket.io-client`: an agent in `loc_1` receives an inbound event, and an agent in `loc_2` does NOT ✅.

### Phase 8: Seed + manual E2E (≈20 min)
- [x] `scripts/seed.ts`: 2 locations, ~20 contacts (some phone-only, some email-only, **several with both phone + email** so their threads mix sms/whatsapp/email), ~200 messages across channels, mixed statuses, some closed/assigned conversations.
- [x] `requests.http` (or curl script) exercising every endpoint, so reviewers can click through.
- [x] Run the full flow by hand: inbound → list → send → watch the status progress over the socket.

### Phase 9: Bonus (only after all win conditions are green)
- [x] Search endpoint (FTS, location scoped, keyset by `(rank, id)` or `(sent_at, id)`).
- [x] Typing indicators / presence via Socket.IO (`typing` relayed to the room, presence via `socket.io` room membership + Redis).
- [x] Design note (§8) in the README.

### Phase 10: Docs + submission (≈30 min)
- [x] `README.md`: run instructions, data model + indexes, idempotency / out-of-order / unread / realtime explanations, **assumptions (§7)**, trade-offs, future improvements.
- [x] `AI_USAGE.md`: tools used, at least one concrete example where the AI was wrong and how it was caught (log these *as you go*).
- [x] `npm test` passes from a clean clone with `docker compose up -d && npm i && npm run migrate && npm test`.
- [ ] Push to GitHub and grant access.

### Suggested layout (keep it flat)
```
src/
  app.ts  server.ts  config.ts  db.ts  redis.ts  realtime.ts  auth.ts  channels.ts
  lib/        normalize.ts  cursor.ts  status.ts
  providers/  mock.ts
  queue/      sendQueue.ts  sendWorker.ts
  modules/
    webhooks/      inbound.ts  status.ts
    conversations/ routes.ts           # list, read, patch, list messages, send
    search/        routes.ts           # bonus
migrations/  001_init.sql
scripts/     migrate.ts  seed.ts
test/        *.test.ts  helpers.ts
docker-compose.yml  README.md  AI_USAGE.md  requests.http
```

---

## 6. 🏆 Win Conditions (Definition of Done), grouped by the official evaluation criteria

> Order of priority follows the weights. **Concurrency (25%) is the biggest bucket**, so nail it first.

### 🔒 Concurrency (25%): duplicates once, unread accurate in parallel, status never backwards
- [x] **C1** Duplicate inbound webhook (same `providerMessageId`) is stored **only once**, and unread only increments once. This includes **parallel duplicates** (e.g. 10 identical webhooks via `Promise.all`), which unique index + `ON CONFLICT DO NOTHING` handles.
- [x] **C2** **50 parallel inbound messages** to one conversation give `unreadCount = 50` (atomic `unread_count + 1`).
- [x] **C3** Parallel first messages from a *new* contact create exactly **one contact + one conversation** (upsert on unique keys, no read-then-write).
- [x] **C4** Status **never moves backwards**. Every permutation of out-of-order callbacks gives the highest-rank status, and `failed` is terminal.
- [x] **C5** A callback before the message is saved is buffered and applied later (advisory lock, no lost update, no 5xx).
- [x] **C6** The worker's own `sent` update can't downgrade a faster `delivered`/`read` callback (same monotonic UPDATE).

### ✅ Correctness (20%): all APIs work, one conversation per contact across channels, no location leaks
- [x] **K1** All endpoints in §4 work end to end (inbound, status, send, list conversations, list messages, read, patch).
- [x] **K2** **One conversation per contact per location across channels.** SMS + WhatsApp from the same phone (different formatting, e.g. `+91 98765 43210` vs `+919876543210`) land in the same conversation, and so does **email when that email is linked to the same contact**.
- [x] **K3** `lastMessageAt` / `lastMessagePreview` / `unreadCount` are correct. An older `sentAt` arriving late doesn't overwrite the preview.
- [x] **K4** Outbound: saved `queued`, sent asynchronously, ~20% mock failure, backoff retries with 3 attempts max, then `failed`.
- [x] **K5** Inbound on a closed conversation reopens it. `/read` resets unread. PATCH assigns/unassigns and opens/closes.
- [x] **K6** Cursor pagination on both lists never duplicates or skips when inserts happen between pages. Conversation filters `status` / `assignedTo` work.
- [x] **K7** **No data leaks between locations:** REST returns 404 for other-location resources, the location param must match the token, realtime rooms are forced from the token, and search is location-scoped.
- [x] **K8** Same phone at two locations gives two separate contacts and conversations.

### 🗄️ Data model (15%): clean schema, right indexes
- [x] **D1** Schema matches §2: contacts partial-unique `(location_id, phone)` and `(location_id, email)`, conversations `(location_id, contact_id)` unique, messages `provider_message_id` unique.
- [x] **D2** Every hot query is index-backed. Verify with `EXPLAIN` (inbox list + each filter, message thread page, status lookup by provider id, search) and paste the plans or summary in the README.
- [x] **D3** Correctness constraints live in the DB (unique indexes, NOT NULL, CHECKs on status/direction), not only in app code.
- [x] **D4** README has a data model diagram + index table explaining *why* each index exists.

### 🧹 Code quality (15%): clean structure, a new channel is easy to add
- [x] **Q1** **Channel registry** (§3.6) is the only channel-specific code. Adding a channel is one entry with no migration, and the README shows a worked example.
- [x] **Q2** Flat, obvious layout (§5). Route → service function → SQL. No dead code, no needless abstraction (§0 minimal code).
- [x] **Q3** Strict TypeScript, zod validation on every input, consistent error shape, no `any`.
- [x] **Q4** Config from env, graceful shutdown, structured logs.

### 🧪 Tests (15%): duplicates, out-of-order statuses, parallel requests
- [x] **T1** Duplicate webhook stored once (sequential **and** parallel). *(PDF required)*
- [x] **T2** Out-of-order status gives the correct final status (multiple permutations + `failed` terminal + callback-before-save). *(PDF required)*
- [x] **T3** 50 parallel inbound give `unreadCount = 50`. *(PDF required)*
- [x] **T4** Pagination correct with inserts between pages, for messages and conversations. *(PDF required)*
- [x] **T5** Cross-channel merge (sms + whatsapp → one conversation). Location isolation (REST + realtime). Outbound retry → `sent` / `failed` after 3 attempts. Closed conversation reopens.
- [x] **T6** Fresh clone → `docker compose up -d && npm i && npm run migrate && npm test` passes. Tests are deterministic (injected RNG, no sleeps).

### 📄 README and AI usage (10%)
- [x] **R1** README: run steps, data model + indexes, how idempotency / out-of-order / unread counts / realtime are handled, **assumptions (§7)**, **trade-offs**, improvements with more time.
- [x] **R2** AI_USAGE.md: tools used and for what, plus **at least one real, specific example** of AI output that was wrong, how it was caught (failing test / review / EXPLAIN) and the fix. Log these *while building* (§11).
- [x] **R3** You can explain every line in a follow-up review.

### ⭐ Bonus (only after everything above is green)
- [x] **B1** Message search.
- [x] **B2** Typing indicators / presence.
- [x] **B3** Design note: 10k inbound msg/s + multi-instance realtime (§8).

---

## 7. ❓ Unclear Points in the PDF → Assumptions

| # | Unclear | Assumption |
|---|---|---|
| A0 | **What is a "location"?** | A tenant: one business or branch (sub-account) with its own numbers, contacts, agents and inbox. `locationId` is the tenant key, and all data is partitioned by it. |
| A1 | **How does an email end up in the same thread as SMS/WhatsApp?** A webhook only carries one identity, and the spec says "match by phone (SMS/WhatsApp) or email (Email)" | A contact has a `phone` and/or `email` (one of each). Inbound matches the column for that channel. If it belongs to an existing contact, the message joins that contact's single conversation. An **unknown** phone/email creates a new contact, because the system never guesses. Links come from seed/CRM data or `PATCH /contacts/:id`. **Merging two existing contacts** (and their conversations) and **multiple phones/emails per contact** (via a `contact_identities` table) are out of scope and noted as future improvements. |
| A2 | **Phone normalization: what default region?** | Use E.164 via libphonenumber-js. Inputs without `+` use a configurable `DEFAULT_COUNTRY` (e.g. `IN`). An unparseable phone gives `400`. Strip a `whatsapp:` prefix if present. |
| A3 | **Is `providerMessageId` unique globally or per channel/provider?** The status callback carries no channel | **Globally unique.** The status webhook can only look up by id, so a global unique index is required. |
| A4 | **What does `to` mean on inbound?** | It's the business's number/address. Stored for audit and not used for routing, since `locationId` is given. |
| A5 | **"Up to 3 attempts": 3 total or 1 + 3 retries?** | **3 total attempts**, with exponential backoff (1s, 2s). Configurable. |
| A6 | **Where does `failed` sit in the order? Can `delivered` arrive after `failed`?** | `failed` can be applied from any state ("at any point") and is **terminal**: nothing overrides it. Documented as a trade-off. |
| A7 | **What does "sent" mean for outbound?** | The provider accepted the message (our worker got a `providerMessageId`). `delivered`/`read` come from callbacks. The worker's `sent` uses the same monotonic update, so a fast `delivered` callback is never downgraded. |
| A8 | **Status for inbound messages?** | `NULL` (statuses apply to outbound only). Status callbacks for inbound ids are no-ops. |
| A9 | **Authentication / agent identity is not specified, but "no data leaks between locations" is graded** | Minimal auth: a signed JWT (HS256, dev secret) with `agentId` + `locationId` claims, used on **REST and WebSocket**. The location always comes from the token, never from client input (§3.5). No login or user management; a `scripts/token.ts` mints dev tokens. Webhooks are unauthenticated in the mock, with HMAC signature verification noted as a production addition. |
| A10 | **`assignedTo`: is there an agents table?** | Free-form agent id string, and `null` unassigns. No agents table. |
| A11 | **Message order: provider `sentAt` or our receive time?** | Order by `sent_at` (provider time for inbound, creation time for outbound), tie-broken by `id`. |
| A12 | **Separate worker process?** | The worker runs in-process by default (simplest for review). It can be started standalone via `npm run worker` for scaling. |
| A13 | **Pagination direction for messages** | Default is the latest page returned in chronological order. `before` gives older messages and `after` gives newer. |
| A14 | **Conversation list while conversations reorder** | Keyset on `(last_message_at, id)` never returns duplicates. A conversation that gets a new message moves *above* the cursor, so the agent sees it via a realtime `conversation.updated` event, not on the next page. This is the standard inbox behaviour and is documented. |
| A15 | **Outbound and unread/preview** | Outbound updates `lastMessageAt`/`preview` but **not** `unreadCount`. Sending a reply doesn't auto-mark the conversation read (explicit `/read`). |
| A16 | **Preview length** | First 120 characters of the body. |
| A17 | **Response to stale, duplicate or unknown status callbacks** | Always `200`, so providers don't retry forever. |
| A18 | **Does outbound on a closed conversation reopen it?** | No. Only inbound reopens (as the spec says). |
| A19 | **Location validity** | `locationId` is an opaque string with no locations table. Any id is accepted. |
| A20 | **Empty body / attachments** | Text only. Body is required and non-empty, max ~4k chars. Attachments are out of scope. |

> Put this table (trimmed) in the README. The PDF explicitly asks for assumptions there.

---

## 8. Scale Design Note (bonus B3, also guides production choices)

**10,000 inbound msgs/sec**
1. **Ingest tier:** stateless webhook pods validate, then push to **Kafka** (or Redis Streams) and return `200` immediately. The partition key is `locationId:normalizedContact`, which gives per-conversation ordering and no cross-partition contention on the same row.
2. **Consumers** write in **micro-batches** (multi-row `INSERT ... ON CONFLICT DO NOTHING`, then one aggregated `UPDATE conversations SET unread_count = unread_count + n` per conversation per batch). This removes hot-row lock thrash.
3. **Postgres:** PgBouncer (transaction pooling), `messages` **partitioned** (hash by `location_id` or range by month), read replicas for inbox reads, and Citus or shard by `location_id` beyond a single primary.
4. Dedupe stays in the DB unique index (source of truth). An optional Redis `SET NX` short-TTL pre-filter cuts DB load from retries.
5. Search moves to OpenSearch fed by CDC once FTS becomes the bottleneck.

**Realtime across multiple instances**
- Socket.IO with the Redis adapter (or Redis Streams / NATS for higher fan-out). Each instance subscribes only to rooms it has sockets for.
- Events come from a **transactional outbox** (or Postgres logical replication / Debezium), so nothing is emitted for rolled-back writes and nothing is lost on crash.
- Load balancer with sticky sessions (needed for Socket.IO polling fallback) or WebSocket-only transport.
- Clients resync on reconnect via REST (`after=<lastCursor>`), since realtime is a hint and REST is the source of truth.

---

## 9. Production Checklist (keep it lean)

- [x] Structured logs (pino via Fastify) with request id and `providerMessageId` in log context.
- [x] Graceful shutdown: stop accepting, drain the worker, close PG/Redis/sockets.
- [x] Config from env only, validated at boot.
- [x] Every input validated with zod. Request body size limit.
- [x] DB pool sizing via env. All queries parameterized (postgres.js does this).
- [x] Idempotent everything: webhooks via unique index, enqueue via `jobId = messageId`.
- [x] Health/readiness endpoints.
- [x] (Mention only) rate limiting, webhook HMAC, auth, metrics (Prometheus), tracing (OTel).

---

## 10. Testing Strategy

- **Integration over unit:** the hard guarantees live in SQL, so test against real Postgres/Redis (docker-compose). Truncate tables between tests.
- Use `app.inject()` for HTTP (no ports) and `socket.io-client` against `app.listen(0)` for realtime.
- **Deterministic mocks:** inject the provider RNG and set backoff to ~10ms in tests. Await job completion through BullMQ `QueueEvents` instead of sleeps.
- Use `Promise.all` for the concurrency tests (50 parallel inbound, parallel duplicate webhooks).
- **Unit tests only for pure functions:** `normalize`, `cursor`, `status_rank` mapping.
- Map each test to a win condition (W1–W12) in its name so reviewers can see coverage.

---

## 11. README / AI_USAGE Notes to Collect While Building

- Keep a running `notes/ai-mistakes.md` while coding. Typical catches: AI used `ON CONFLICT DO NOTHING` for find-or-create (returns no row on conflict), offset pagination, read-then-write unread counts (race), regex phone normalization, emitting realtime events before commit.
- Trade-offs to state: Postgres over Mongo, in-process worker, `failed` is terminal, unknown identities aren't auto-linked (no fuzzy matching) and existing contacts can't be merged, at-most-once realtime without an outbox, minimal JWT auth only.
- With more time: transactional outbox, merging contacts + their conversations, attachments, webhook signatures, auth/RBAC, metrics, partitioning, OpenSearch.
