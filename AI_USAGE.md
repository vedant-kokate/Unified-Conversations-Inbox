# AI Usage

## Tools

| Tool | Used for |
|---|---|
| **Claude Code** | Reading the assignment PDF and drafting the build plan (`task.md`): DB comparison, phases, win conditions, open questions. Discussing design trade-offs. Generating code and tests phase by phase. Running the test suite after each phase. Drafting the README. |

How I worked: one phase at a time (scaffold, schema, inbound, status, outbound, inbox APIs, realtime, seed/E2E, search). Each phase ended with `npm test` passing before the next began. I reviewed every file and pushed back on designs I didn't agree with. For the concurrency guarantees, I didn't trust a passing test by itself: I broke the code on purpose to confirm the test fails.

## Where the AI was wrong, and how it was caught

### 1. Pagination silently skipped messages (timestamp precision)
**What the AI generated:** `sent_at timestamptz` and a cursor holding `last.sentAt.toISOString()` from the row returned by the driver.

**Why it was wrong:** Postgres stores microseconds, but a JavaScript `Date` only holds milliseconds. Outbound messages are stamped with `now()` (e.g. `10:00:00.123456`). The cursor round-trips as `10:00:00.123`, which is *earlier* than the real row. The next "older" page uses `WHERE (sent_at, id) < cursor`, so any message in the same millisecond with more microseconds than the cursor is skipped. Inbound messages (millisecond `sentAt` from the payload) didn't show it, so the first pagination tests passed.

**How it was caught:** while writing the cursor encoder, I asked where the timestamp's precision is lost. I then wrote a test that inserts 12 outbound messages with `now()` in one statement and pages through them 5 at a time. On the original schema it returned **6 of 13** rows.

**Fix:** `timestamptz(3)` on `sent_at` and `last_message_at`, so the stored value matches what a `Date` can represent. The test now returns 13 of 13. I also re-ran it against the old schema to confirm it fails without the fix.

### 2. The design over-split contacts, then over-engineered the fix
**What the AI proposed first:** email contacts and phone contacts are always separate people, so an email never joins the SMS/WhatsApp thread.

**Why it was wrong:** I re-read the spec. It says to *match* by phone for SMS/WhatsApp and by email for email, and that "messages from all channels go into the same conversation". Nothing says a contact can't have both. Real inboxes (GoHighLevel, Intercom, Front) keep phone and email on one contact.

**Then:** the AI's fix was a `contact_identities` table with a pre-generated id and a deferred foreign key, to make find-or-create race-safe. I asked why the contact can't simply have `phone` and `email` columns. It can: partial unique indexes per location, with a one-statement `ON CONFLICT` upsert. That's simpler to test and explain, and adding a new identity type costs one column. The identities table is listed as a future option.

### 3. Channel-specific logic leaked out of the channel registry
**What the AI generated:** the send worker picked the destination with SQL `CASE WHEN channel IN ('sms','whatsapp') THEN phone ELSE email END`.

**Why it was wrong:** the grading asks that "a new channel is easy to add", and the design says `src/channels.ts` is the only place that knows about channels. Adding a channel would have meant finding and editing this query too.

**Fix:** the worker returns both `phone` and `email` and picks `contact[channels[channel].identity]`.

### 4. The advisory lock: kept, but I made the AI prove it was needed
The AI added `pg_advisory_xact_lock` around status callbacks and the worker's "attach provider id" step. Since that's the kind of thing that looks plausible and might do nothing, I asked for proof. I temporarily replaced the lock with `SELECT 1` and ran the concurrent race test (callback vs. attach, 20 rounds). It failed **5 out of 5 runs** (`expected 'sent' to be 'delivered'`, so the callback was lost), and it passes with the lock. That test is now the guard.

### 5. A `/read` call failed from real HTTP clients
All `app.inject` tests passed, but the manual end-to-end run against the live server got `400 Body cannot be empty when content-type is set to 'application/json'` on `POST /conversations/:id/read`. Fastify rejects an empty JSON body, and many clients send that header on body-less POSTs. The fix wraps Fastify's default safe JSON parser so an empty body is treated as no body (malformed JSON still returns 400), plus a regression test.

## What I verified myself
- Each test that guards a concurrency rule fails when the guard is removed: the lock (#4) and millisecond precision (#1).
- `EXPLAIN ANALYZE` on 1M messages / 50k conversations: every hot query uses its intended index (numbers are in the README).
- A manual run against the live server with a socket client: inbound, duplicate, send with a real mock retry, out-of-order statuses, buffered early callback, read, cross-location 404, and the event stream.
