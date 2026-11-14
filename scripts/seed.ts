// Dev data: 2 locations x 12 contacts (phone-only, email-only, and phone+email with mixed-channel threads).
import { randomUUID } from 'node:crypto';
import { signToken } from '../src/auth.js';
import { sql } from '../src/db.js';
import { receiveInbound } from '../src/modules/inbound.js';
import { redis } from '../src/redis.js';

const names = ['Rahul', 'Priya', 'Amit', 'Sneha', 'Vikram', 'Ananya', 'Rohan', 'Kavya', 'Arjun', 'Isha', 'Karan', 'Meera'];
const inboundBodies = ['Is the offer still valid?', 'What are your opening hours?', 'Can I reschedule my appointment?', 'Thanks!', 'Do you deliver on Sundays?', 'Please call me back.'];
const outboundBodies = ['Yes, valid till Friday!', 'We are open 9am to 7pm.', 'Sure, which day works for you?', 'You are welcome!', 'Our agent will call you shortly.'];
const statuses = ['sent', 'delivered', 'read', 'read', 'failed'] as const;
const pick = <T>(xs: readonly T[], i: number) => xs[i % xs.length]!;

await sql`TRUNCATE messages, conversations, contacts, pending_status_events CASCADE`;
const start = Date.now() - 7 * 24 * 3600_000;

for (const [l, locationId] of ['loc_1', 'loc_2'].entries()) {
  for (let i = 0; i < names.length; i++) {
    const kind = i % 3; // 0 phone only, 1 email only, 2 phone + email
    const phone = `+91 98765 ${l + 1}${String(i).padStart(4, '0')}`;
    const email = `${names[i]!.toLowerCase()}.${locationId}@example.com`;
    const channelsFor = kind === 0 ? ['sms', 'whatsapp'] : kind === 1 ? ['email'] : ['sms', 'whatsapp', 'email'];
    let conversationId = '';

    for (let m = 0; m < 10; m++) {
      const sentAt = new Date(start + (i * 10 + m) * 13 * 60_000);
      const channel = pick(channelsFor, m);
      if (m % 2 === 0) {
        if (kind === 2 && m === 2) await sql`UPDATE contacts SET email = ${email}, name = ${names[i]!} WHERE location_id = ${locationId} AND phone = ${phone.replaceAll(' ', '')}`;
        const from = channel === 'email' ? email : phone;
        const res = await receiveInbound({ providerMessageId: `seed_${randomUUID()}`, locationId, channel: channel as 'sms', from, to: 'business', body: pick(inboundBodies, i + m), sentAt });
        conversationId = res.conversationId;
      } else {
        await sql`
          INSERT INTO messages (conversation_id, location_id, direction, channel, body, status, provider_message_id, sent_at, attempts)
          VALUES (${conversationId}, ${locationId}, 'outbound', ${channel}, ${pick(outboundBodies, i + m)}, ${pick(statuses, i + m)}, ${`seed_${randomUUID()}`}, ${sentAt}, 1)`;
      }
    }
    await sql`UPDATE contacts SET name = ${names[i]!} WHERE id = (SELECT contact_id FROM conversations WHERE id = ${conversationId})`;
    if (i % 4 === 0) await sql`UPDATE conversations SET status = 'closed', unread_count = 0 WHERE id = ${conversationId}`;
    if (i % 5 === 1) await sql`UPDATE conversations SET assigned_to = ${`agent_${(i % 2) + 1}`} WHERE id = ${conversationId}`;
  }
}

// Outbound rows were inserted directly, so recompute each conversation's summary from its latest message.
await sql`
  UPDATE conversations cv SET last_message_at = m.sent_at, last_message_preview = left(m.body, 120)
  FROM (SELECT DISTINCT ON (conversation_id) conversation_id, sent_at, body FROM messages
        ORDER BY conversation_id, sent_at DESC, id DESC) m
  WHERE m.conversation_id = cv.id`;

const [counts] = await sql`SELECT (SELECT count(*) FROM contacts) contacts, (SELECT count(*) FROM conversations) conversations, (SELECT count(*) FROM messages) messages`;
console.log('Seeded', counts);
console.log(`\nAgent tokens (12h):\n  loc_1: ${signToken({ agentId: 'agent_1', locationId: 'loc_1' })}\n  loc_2: ${signToken({ agentId: 'agent_2', locationId: 'loc_2' })}`);
await sql.end();
await redis.quit();
