# AI Usage

## Tools

| Tool | Used for |
|---|---|
| **Claude Code** | Reading the assignment PDF and drafting a build plan (`task.md`). Discussing the design with me. Writing the code and tests phase by phase. Running the tests. Building the load simulation. Drafting the README. |

How I worked: I asked for a plan first, went through it, and asked questions about the design (data model, the pagination cursor, Postgres vs MongoDB at scale) before any code was written. Then I had it build one phase at a time, with tests passing at the end of each phase. Later I asked for a load simulation to see how the system behaves with a lot of data and traffic, had it analyse the results, and chose which of the problems it found to fix.

## Where the AI was wrong, and how I fixed it

### 1. It split one person into separate contacts by channel
**What the AI proposed:** email contacts and phone contacts were always separate people. An email from a customer would never join their SMS/WhatsApp conversation.

**How I caught it:** this didn't match what I expected from a "unified" inbox, so I asked whether the PDF actually requires it. It doesn't. The PDF says to *match* contacts by phone for SMS/WhatsApp and by email for email, and that "messages from all channels go into the same conversation". Nothing says a contact can't have both. Unified inboxes generally keep phone and email on one contact.

**Fix:** a contact can have a phone, an email, or both. Messages on any channel from that contact go into its single conversation.

### 2. Its fix was more complex than needed
This wasn't a bug, but I changed it to keep the code minimal.

**What the AI proposed:** to support phone and email on one contact, a separate `contact_identities` table, with extra machinery to keep find-or-create race-safe.

**What I asked:** why not store `phone` and `email` directly on the contact, since the current scope only uses those two.

**Fix:** two columns on `contacts`, each with a unique index per location, and a one-statement upsert. It's less code and easier to test and explain. The identities table is noted in the README as an option if more identity types are needed later.

## Bugs found by tests during development

The AI's own test runs caught these and it fixed them. I didn't catch them, but I've gone through each one:

- **Pagination skipped messages.** Postgres stores microseconds and JavaScript dates only milliseconds, so a cursor could land slightly before the real row. Fixed by storing millisecond timestamps (`timestamptz(3)`). The regression test fails without the fix.
- **An early status callback could be lost** if it raced with the worker saving the provider id. An advisory lock prevents this; the race test fails without it.
- **The load simulation found:** no load shedding (requests waited seconds under overload, so 503 shedding was added), and a Postgres checkpoint stall with default settings (tuned in `docker-compose.yml`). I asked for the analysis and chose which problems to fix.
