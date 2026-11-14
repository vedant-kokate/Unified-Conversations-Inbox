import { randomUUID } from 'node:crypto';
import { afterAll, beforeEach } from 'vitest';
import { buildApp } from '../src/app.js';
import { signToken } from '../src/auth.js';
import { closeQueue } from '../src/modules/outbound.js';
import { sql } from '../src/db.js';
import { redis } from '../src/redis.js';

export const resetDb = () =>
  sql`TRUNCATE messages, conversations, contacts, pending_status_events RESTART IDENTITY CASCADE`;

/** App instance for a test file: clean DB before each test, close everything after the file. */
export function useApp() {
  const app = buildApp();
  beforeEach(resetDb);
  afterAll(async () => {
    await app.close();
    await closeQueue();
    await Promise.all([sql.end(), redis.quit()]);
  });
  return app;
}

type App = ReturnType<typeof buildApp>;

export const inboundPayload = (o: Record<string, unknown> = {}) => ({
  providerMessageId: `SM_${randomUUID()}`,
  locationId: 'loc_1',
  channel: 'sms',
  from: '+91 98765 43210',
  to: '+91 80000 00000',
  body: 'Is the offer still valid?',
  sentAt: new Date().toISOString(),
  ...o,
});

export const postInbound = (app: App, o: Record<string, unknown> = {}) =>
  app.inject({ method: 'POST', url: '/webhooks/inbound', payload: inboundPayload(o) });

export const count = async (table: 'contacts' | 'conversations' | 'messages') =>
  (await sql<{ n: number }[]>`SELECT count(*)::int AS n FROM ${sql(table)}`)[0]!.n;

export const getConversation = async (id: string) =>
  (await sql`SELECT * FROM conversations WHERE id = ${id}`)[0]!;

/** An outbound message row in a fresh conversation (status queued, provider id optional). */
export async function insertOutbound(app: App, providerMessageId: string | null = null) {
  const { conversationId } = (await postInbound(app)).json();
  const [m] = await sql<{ id: string }[]>`
    INSERT INTO messages (conversation_id, location_id, direction, channel, body, status, provider_message_id, sent_at)
    VALUES (${conversationId}, 'loc_1', 'outbound', 'whatsapp', 'Yes, valid till Friday!', 'queued', ${providerMessageId}, now())
    RETURNING id`;
  return m!.id;
}

export const postStatus = (app: App, providerMessageId: string, status: string) =>
  app.inject({
    method: 'POST',
    url: '/webhooks/status',
    payload: { providerMessageId, status, timestamp: new Date().toISOString() },
  });

export const messageStatus = async (id: string) =>
  (await sql<{ status: string | null }[]>`SELECT status FROM messages WHERE id = ${id}`)[0]!.status;

/** Authorization header for an agent of the given location. */
export const auth = (locationId = 'loc_1', agentId = 'agent_1') => ({
  authorization: `Bearer ${signToken({ agentId, locationId })}`,
});
