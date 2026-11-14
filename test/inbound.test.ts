import { describe, expect, it } from 'vitest';
import { sql } from '../src/db.js';
import { count, getConversation, postInbound, useApp } from './helpers.js';

const app = useApp();

describe('POST /webhooks/inbound', () => {
  it('creates contact, conversation and message, and updates conversation summary', async () => {
    const sentAt = '2026-10-28T10:15:00.000Z';
    const res = await postInbound(app, { sentAt, body: 'Is the offer still valid?' });
    expect(res.statusCode).toBe(200);
    const { duplicate, conversationId } = res.json();
    expect(duplicate).toBe(false);

    const [contact] = await sql`SELECT * FROM contacts`;
    expect(contact!.phone).toBe('+919876543210'); // normalized to E.164
    const conv = await getConversation(conversationId);
    expect(conv).toMatchObject({ unreadCount: 1, status: 'open', lastMessagePreview: 'Is the offer still valid?' });
    expect(conv.lastMessageAt.toISOString()).toBe(sentAt);
  });

  it('[W1] a duplicate webhook is stored only once', async () => {
    const first = await postInbound(app, { providerMessageId: 'SM_dup' });
    const second = await postInbound(app, { providerMessageId: 'SM_dup' });
    expect(second.statusCode).toBe(200);
    expect(second.json()).toMatchObject({ duplicate: true, messageId: first.json().messageId });
    expect(await count('messages')).toBe(1);
    expect((await getConversation(first.json().conversationId)).unreadCount).toBe(1);
  });

  it('[W1] parallel duplicate webhooks are stored only once', async () => {
    const results = await Promise.all(Array.from({ length: 10 }, () => postInbound(app, { providerMessageId: 'SM_dup' })));
    expect(results.every((r) => r.statusCode === 200)).toBe(true);
    expect(results.filter((r) => !r.json().duplicate)).toHaveLength(1);
    expect(await count('messages')).toBe(1);
    expect((await getConversation(results[0]!.json().conversationId)).unreadCount).toBe(1);
  });

  it('[W3] 50 parallel inbound messages from a new contact -> 1 contact, 1 conversation, unreadCount = 50', async () => {
    const results = await Promise.all(Array.from({ length: 50 }, (_, i) => postInbound(app, { body: `msg ${i}` })));
    expect(results.every((r) => r.statusCode === 200)).toBe(true);
    expect(await count('contacts')).toBe(1);
    expect(await count('conversations')).toBe(1);
    expect(await count('messages')).toBe(50);
    expect((await getConversation(results[0]!.json().conversationId)).unreadCount).toBe(50);
  });

  it('SMS and WhatsApp from the same phone (different formatting) share one conversation', async () => {
    const a = await postInbound(app, { channel: 'sms', from: '+91 98765 43210' });
    const b = await postInbound(app, { channel: 'whatsapp', from: 'whatsapp:+919876543210' });
    expect(b.json().conversationId).toBe(a.json().conversationId);
    expect((await getConversation(a.json().conversationId)).unreadCount).toBe(2);
  });

  it('an unknown email creates a new contact; an email linked to a contact joins its conversation', async () => {
    const phone = await postInbound(app, { channel: 'sms' });
    const unknown = await postInbound(app, { channel: 'email', from: 'stranger@example.com' });
    expect(unknown.json().conversationId).not.toBe(phone.json().conversationId);

    await sql`UPDATE contacts SET email = 'rahul@example.com' WHERE phone = '+919876543210'`;
    const linked = await postInbound(app, { channel: 'email', from: '  Rahul@Example.com ' });
    expect(linked.json().conversationId).toBe(phone.json().conversationId);
  });

  it('the same phone at two locations gives two separate contacts and conversations', async () => {
    const a = await postInbound(app, { locationId: 'loc_1' });
    const b = await postInbound(app, { locationId: 'loc_2' });
    expect(b.json().conversationId).not.toBe(a.json().conversationId);
    expect(await count('contacts')).toBe(2);
  });

  it('an inbound message reopens a closed conversation', async () => {
    const { conversationId } = (await postInbound(app)).json();
    await sql`UPDATE conversations SET status = 'closed' WHERE id = ${conversationId}`;
    await postInbound(app);
    expect((await getConversation(conversationId)).status).toBe('open');
  });

  it('a late message with an older sentAt counts as unread but does not overwrite preview/lastMessageAt', async () => {
    const { conversationId } = (await postInbound(app, { sentAt: '2026-10-28T10:20:00Z', body: 'newer' })).json();
    await postInbound(app, { sentAt: '2026-10-28T10:15:00Z', body: 'older' });
    const conv = await getConversation(conversationId);
    expect(conv).toMatchObject({ unreadCount: 2, lastMessagePreview: 'newer' });
    expect(conv.lastMessageAt.toISOString()).toBe('2026-10-28T10:20:00.000Z');
  });

  it('rejects invalid payloads with 400', async () => {
    expect((await postInbound(app, { channel: 'fax' })).statusCode).toBe(400);
    expect((await postInbound(app, { from: 'not-a-phone' })).statusCode).toBe(400);
    expect((await postInbound(app, { channel: 'email', from: 'nope' })).statusCode).toBe(400);
    expect((await postInbound(app, { sentAt: 'yesterday' })).statusCode).toBe(400);
    expect((await postInbound(app, { providerMessageId: undefined })).statusCode).toBe(400);
    expect(await count('messages')).toBe(0);
  });
});
