// Production-sized data for the load simulation. Recreates the sim database, then bulk-inserts with SQL.
// npm run sim:backfill -- --locations 5 --contacts 100000 --messages 2000000
import { parseArgs } from 'node:util';
import postgres from 'postgres';
import { config } from '../src/config.js';
import { migrate } from '../src/migrate.js';

const { values } = parseArgs({
  options: {
    locations: { type: 'string', default: '5' },
    contacts: { type: 'string', default: '100000' },
    messages: { type: 'string', default: '2000000' },
  },
});
const L = Number(values.locations), C = Number(values.contacts), M = Number(values.messages);

const url = new URL(config.DATABASE_URL);
const dbName = url.pathname.slice(1);
if (!dbName.endsWith('_sim')) throw new Error(`Refusing to recreate "${dbName}": backfill only runs against a *_sim database (see sim.env)`);

const admin = postgres({ ...pgOpts(), database: 'postgres' });
await admin.unsafe(`DROP DATABASE IF EXISTS ${dbName} WITH (FORCE)`);
await admin.unsafe(`CREATE DATABASE ${dbName}`);
await admin.end();

const sql = postgres({ ...pgOpts(), database: dbName });
await migrate(sql);

const t0 = Date.now();
const step = async (label: string, run: () => Promise<unknown>) => {
  const t = Date.now();
  await run();
  console.log(`${label.padEnd(44)} ${((Date.now() - t) / 1000).toFixed(1)}s`);
};

// Contact i: kind i%3 = phone only / email only / both. Phones +9170xxxxxxxx (the simulator uses +9179… for new ones).
await step(`contacts (${C.toLocaleString()})`, () => sql`
  INSERT INTO contacts (location_id, name, phone, email)
  SELECT 'loc_' || (1 + i % ${L}), 'Contact ' || i,
         CASE WHEN i % 3 <> 1 THEN '+9170' || lpad(i::text, 8, '0') END,
         CASE WHEN i % 3 <> 0 THEN 'user' || i || '@example.com' END
  FROM generate_series(1, ${C}) i`);

await step(`conversations (${C.toLocaleString()})`, () => sql`
  INSERT INTO conversations (location_id, contact_id, last_message_at, status, assigned_to)
  SELECT location_id, id, now() - interval '91 days',
         CASE WHEN random() < 0.25 THEN 'closed' ELSE 'open' END,
         CASE WHEN random() < 0.2 THEN 'agent_' || (1 + floor(random() * 5)::int) END
  FROM contacts`);

await sql`CREATE TABLE bf_conv AS
  SELECT row_number() OVER () AS n, cv.id, cv.location_id, c.phone IS NOT NULL AS has_phone, c.email IS NOT NULL AS has_email
  FROM conversations cv JOIN contacts c ON c.id = cv.contact_id`;
await sql`CREATE UNIQUE INDEX ON bf_conv (n)`;

// Drop the message indexes during the bulk load and rebuild them after (much faster than maintaining them per row).
const indexes = await sql<{ def: string; name: string }[]>`
  SELECT indexdef AS def, indexname AS name FROM pg_indexes WHERE tablename = 'messages' AND indexname <> 'messages_pkey'`;
for (const i of indexes) await sql.unsafe(`DROP INDEX ${i.name}`);

// Skewed: power(random(), 2) gives a few very long threads and a long tail of short ones, like a real inbox.
const CHUNK = 250_000;
for (let from = 1; from <= M; from += CHUNK) {
  const to = Math.min(M, from + CHUNK - 1);
  await step(`messages ${from.toLocaleString()}-${to.toLocaleString()}`, () => sql`
    INSERT INTO messages (conversation_id, location_id, direction, channel, body, status, provider_message_id, sent_at, attempts)
    SELECT c.id, c.location_id, s.direction,
           CASE WHEN NOT c.has_phone THEN 'email'
                WHEN NOT c.has_email THEN (ARRAY['sms', 'whatsapp'])[1 + s.g % 2]
                ELSE (ARRAY['sms', 'whatsapp', 'email'])[1 + s.g % 3] END,
           (ARRAY['Is the offer still valid?', 'What are your opening hours?', 'Can I reschedule my appointment?',
                  'Do you deliver on Sundays?', 'Please call me back about the invoice', 'Yes, valid till Friday!',
                  'We are open 9am to 7pm', 'Your order has been shipped'])[1 + s.g % 8] || ' (ref ' || s.g || ')',
           CASE WHEN s.direction = 'outbound' THEN (ARRAY['sent', 'delivered', 'read', 'read', 'failed'])[1 + s.g % 5] END,
           'bf_' || s.g,
           now() - interval '90 days' * random(),
           CASE WHEN s.direction = 'outbound' THEN 1 ELSE 0 END
    FROM (SELECT g, 1 + floor(${C} * power(random(), 2))::int AS n,
                 CASE WHEN random() < 0.6 THEN 'inbound' ELSE 'outbound' END AS direction
          FROM generate_series(${from}::int, ${to}::int) g) s
    JOIN bf_conv c USING (n)`);
}

for (const i of indexes) await step(`index ${i.name}`, () => sql.unsafe(i.def));
await sql`DROP TABLE bf_conv`;

// Conversation summaries: latest message, and unread = inbound messages after the last outbound reply.
await step('conversation summaries', () => sql`
  WITH last AS (
    SELECT DISTINCT ON (conversation_id) conversation_id, sent_at, body
    FROM messages ORDER BY conversation_id, sent_at DESC, id DESC
  ), unread AS (
    SELECT conversation_id,
           count(*) FILTER (WHERE direction = 'inbound' AND sent_at > coalesce(last_out, '-infinity')) AS n
    FROM (SELECT conversation_id, direction, sent_at,
                 max(sent_at) FILTER (WHERE direction = 'outbound') OVER (PARTITION BY conversation_id) AS last_out
          FROM messages) x
    GROUP BY conversation_id
  )
  UPDATE conversations cv SET last_message_at = last.sent_at, last_message_preview = left(last.body, 120),
         unread_count = CASE WHEN cv.status = 'closed' THEN 0 ELSE unread.n END
  FROM last JOIN unread USING (conversation_id)
  WHERE cv.id = last.conversation_id`);

await step('vacuum analyze', () => sql`VACUUM ANALYZE`);

const [counts] = await sql`
  SELECT (SELECT count(*) FROM contacts) AS contacts, (SELECT count(*) FROM conversations) AS conversations,
         (SELECT count(*) FROM messages) AS messages, pg_size_pretty(pg_database_size(current_database())) AS size`;
console.log(`\nDone in ${((Date.now() - t0) / 1000).toFixed(1)}s:`, counts);
await sql.end();

function pgOpts() {
  return { host: url.hostname, port: Number(url.port || 5432), username: url.username, password: url.password, onnotice: () => {} };
}
