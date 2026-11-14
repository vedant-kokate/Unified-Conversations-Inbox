import { randomUUID } from 'node:crypto';
import type { Worker } from 'bullmq';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { sql } from '../src/db.js';
import { startSendWorker } from '../src/modules/outbound.js';
import { mockProvider } from '../src/providers/mock.js';
import { auth, getConversation, postInbound, useApp } from './helpers.js';

const app = useApp();
let worker: Worker;
beforeAll(() => {
  worker = startSendWorker();
});
afterAll(() => worker.close());
beforeEach(() => {
  mockProvider.failureRate = 0;
  mockProvider.random = Math.random;
});

const send = (conversationId: string, payload: object, headers: object = auth()) =>
  app.inject({ method: 'POST', url: `/conversations/${conversationId}/messages`, headers, payload });

const newConversation = async (o: Record<string, unknown> = {}) => (await postInbound(app, o)).json().conversationId as string;

const waitForStatus = (id: string, status: string) =>
  vi.waitFor(
    async () => {
      const [m] = await sql`SELECT * FROM messages WHERE id = ${id}`;
      expect(m!.status).toBe(status);
      return m!;
    },
    { timeout: 5000, interval: 20 },
  );

describe('POST /conversations/:id/messages', () => {
  it('saves as queued, updates the conversation, then the worker sends it -> sent', async () => {
    const convId = await newConversation();
    const res = await send(convId, { channel: 'whatsapp', body: 'Yes, valid till Friday!' });
    expect(res.statusCode).toBe(202);
    expect(res.json()).toMatchObject({ status: 'queued', direction: 'outbound', channel: 'whatsapp' });

    const conv = await getConversation(convId);
    expect(conv).toMatchObject({ lastMessagePreview: 'Yes, valid till Friday!', unreadCount: 1 }); // outbound doesn't bump unread

    const m = await waitForStatus(res.json().id, 'sent');
    expect(m.providerMessageId).toMatch(/^whatsapp_/);
    expect(m.attempts).toBe(1);
  });

  it('retries a failing provider and marks the message failed after 3 attempts', async () => {
    mockProvider.failureRate = 1;
    const res = await send(await newConversation(), { channel: 'sms', body: 'hello' });
    const m = await waitForStatus(res.json().id, 'failed');
    expect(m.attempts).toBe(3);
    expect(m.lastError).toMatch(/transient failure/);
    expect(m.providerMessageId).toBeNull();
  });

  it('succeeds on the 3rd attempt when the provider fails twice', async () => {
    const rolls = [0, 0, 0.99]; // fail, fail, succeed
    mockProvider.failureRate = 0.5;
    mockProvider.random = () => rolls.shift() ?? 0.99;
    const res = await send(await newConversation(), { channel: 'sms', body: 'hello' });
    const m = await waitForStatus(res.json().id, 'sent');
    expect(m.attempts).toBe(3);
  });

  it('the mock provider fails about 20% of the time by default', async () => {
    mockProvider.failureRate = 0.2;
    const results = await Promise.allSettled(Array.from({ length: 5000 }, () => mockProvider.send('sms', 'x', 'y')));
    const failRate = results.filter((r) => r.status === 'rejected').length / results.length;
    expect(failRate).toBeGreaterThan(0.17);
    expect(failRate).toBeLessThan(0.23);
  });

  it('422 when the contact has no address for the channel (phone contact, email channel)', async () => {
    const res = await send(await newConversation(), { channel: 'email', body: 'hi' });
    expect(res.statusCode).toBe(422);
    expect(await sql`SELECT * FROM messages WHERE direction = 'outbound'`).toHaveLength(0);
  });

  it('can reply by email once the contact has an email', async () => {
    const convId = await newConversation();
    await sql`UPDATE contacts SET email = 'rahul@example.com'`;
    const res = await send(convId, { channel: 'email', body: 'hi' });
    expect(res.statusCode).toBe(202);
    await waitForStatus(res.json().id, 'sent');
  });

  it('401 without a valid token; 404 for another location or unknown conversation; 400 for bad input', async () => {
    const convId = await newConversation({ locationId: 'loc_1' });
    const body = { channel: 'sms', body: 'hi' };
    expect((await send(convId, body, {})).statusCode).toBe(401);
    expect((await send(convId, body, { authorization: 'Bearer forged' })).statusCode).toBe(401);
    expect((await send(convId, body, auth('loc_2'))).statusCode).toBe(404);
    expect((await send(randomUUID(), body)).statusCode).toBe(404);
    expect((await send('not-a-uuid', body)).statusCode).toBe(400);
    expect((await send(convId, { channel: 'fax', body: 'hi' })).statusCode).toBe(400);
    expect((await send(convId, { channel: 'sms', body: '   ' })).statusCode).toBe(400);
    expect(await sql`SELECT * FROM messages WHERE direction = 'outbound'`).toHaveLength(0);
  });
});
