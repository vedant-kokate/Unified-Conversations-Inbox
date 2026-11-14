import { randomUUID } from 'node:crypto';
import { describe, expect, it } from 'vitest';
import { sql } from '../src/db.js';
import { auth, getConversation, postInbound, useApp } from './helpers.js';

const app = useApp();

const get = (url: string, headers: object = auth()) => app.inject({ method: 'GET', url, headers });
const phone = (i: number) => `+91 98765 4${String(i).padStart(4, '0')}`;
const at = (minute: number) => new Date(Date.UTC(2026, 9, 28, 10, minute)).toISOString();

/** Follow nextCursor until the end, inserting `between()` after the first page. */
async function collectPages(firstUrl: string, param: string, between: () => Promise<unknown>) {
  const ids: string[] = [];
  let url: string | null = firstUrl;
  let page = 0;
  while (url) {
    const res = await get(url);
    expect(res.statusCode).toBe(200);
    const { data, nextCursor } = res.json();
    ids.push(...data.map((d: { id: string }) => d.id));
    if (page++ === 0) await between();
    url = nextCursor ? `${firstUrl}&${param}=${nextCursor}` : null;
  }
  return ids;
}

describe('GET /locations/:locationId/conversations', () => {
  it('lists conversations by latest message, with contact info, and filters by status/assignedTo', async () => {
    const a = (await postInbound(app, { from: phone(1), sentAt: at(1) })).json().conversationId;
    const b = (await postInbound(app, { from: phone(2), sentAt: at(3) })).json().conversationId;
    const c = (await postInbound(app, { from: phone(3), sentAt: at(2) })).json().conversationId;
    await sql`UPDATE conversations SET status = 'closed' WHERE id = ${c}`;
    await sql`UPDATE conversations SET assigned_to = 'agent_7' WHERE id = ${a}`;

    const all = (await get('/locations/loc_1/conversations')).json();
    expect(all.data.map((d: { id: string }) => d.id)).toEqual([b, c, a]);
    expect(all.data[0].contact).toMatchObject({ phone: '+919876540002' });
    expect(all.nextCursor).toBeNull();

    const open = (await get('/locations/loc_1/conversations?status=open')).json();
    expect(open.data.map((d: { id: string }) => d.id)).toEqual([b, a]);
    const mine = (await get('/locations/loc_1/conversations?assignedTo=agent_7')).json();
    expect(mine.data.map((d: { id: string }) => d.id)).toEqual([a]);
  });

  it('[W4] pagination has no duplicates or skips when new conversations arrive between pages', async () => {
    for (let i = 0; i < 25; i++) await postInbound(app, { from: phone(i), sentAt: at(i) });
    const original = (await sql`SELECT id FROM conversations`).map((r) => r.id);

    const seen = await collectPages('/locations/loc_1/conversations?limit=10', 'cursor', async () => {
      for (let i = 100; i < 105; i++) await postInbound(app, { from: phone(i), sentAt: at(40 + i) });
    });
    expect(seen).toHaveLength(25);
    expect(new Set(seen).size).toBe(25);
    expect(new Set(seen)).toEqual(new Set(original));
  });

  it('a conversation that gets a new message between pages moves to the top and is never returned twice', async () => {
    for (let i = 0; i < 25; i++) await postInbound(app, { from: phone(i), sentAt: at(i) });
    const seen = await collectPages('/locations/loc_1/conversations?limit=10', 'cursor', () =>
      postInbound(app, { from: phone(3), sentAt: at(59) }), // an old conversation (on page 3) becomes the newest
    );
    expect(new Set(seen).size).toBe(seen.length); // no duplicates
  });

  it('rejects other locations (404) and bad cursors (400)', async () => {
    expect((await get('/locations/loc_2/conversations')).statusCode).toBe(404);
    expect((await get('/locations/loc_1/conversations', {})).statusCode).toBe(401);
    expect((await get('/locations/loc_1/conversations?cursor=garbage')).statusCode).toBe(400);
    expect((await get('/locations/loc_1/conversations?limit=1000')).statusCode).toBe(400);
  });
});

describe('GET /conversations/:id/messages', () => {
  const seedThread = async (n: number, sentAt: (i: number) => string) => {
    let convId = '';
    for (let i = 0; i < n; i++) convId = (await postInbound(app, { body: `m${i}`, sentAt: sentAt(i) })).json().conversationId;
    return convId;
  };

  it('returns the latest page in chronological order; before= pages back', async () => {
    const convId = await seedThread(5, at);
    const page1 = (await get(`/conversations/${convId}/messages?limit=3`)).json();
    expect(page1.data.map((m: { body: string }) => m.body)).toEqual(['m2', 'm3', 'm4']);
    const page2 = (await get(`/conversations/${convId}/messages?limit=3&before=${page1.nextCursor}`)).json();
    expect(page2.data.map((m: { body: string }) => m.body)).toEqual(['m0', 'm1']);
    expect(page2.nextCursor).toBeNull();
  });

  it('[W4] paging back stays correct when new messages arrive between page requests; after= fetches the new ones', async () => {
    const convId = await seedThread(25, at);
    const original = (await sql`SELECT id FROM messages ORDER BY sent_at, id`).map((r) => r.id);
    const newestOriginal = original.at(-1);

    const seen = await collectPages(`/conversations/${convId}/messages?limit=10`, 'before', async () => {
      for (let i = 0; i < 5; i++) await postInbound(app, { body: `new${i}`, sentAt: at(30 + i) });
    });
    expect(seen).toHaveLength(25);
    expect(new Set(seen)).toEqual(new Set(original));

    // Catch up on what arrived since the first page, from the newest message the client had.
    const [last] = await sql`SELECT sent_at, id FROM messages WHERE id = ${newestOriginal}`;
    const cursor = Buffer.from(JSON.stringify({ t: last!.sentAt.toISOString(), id: last!.id })).toString('base64url');
    const newer = (await get(`/conversations/${convId}/messages?after=${cursor}`)).json();
    expect(newer.data.map((m: { body: string }) => m.body)).toEqual(['new0', 'new1', 'new2', 'new3', 'new4']);
  });

  it('messages with identical timestamps are neither skipped nor duplicated (id tie-breaker)', async () => {
    const convId = await seedThread(15, () => at(5));
    const seen = await collectPages(`/conversations/${convId}/messages?limit=4`, 'before', async () => {});
    expect(new Set(seen).size).toBe(15);
  });

  it('outbound messages created with now() paginate correctly (ms-precision timestamps)', async () => {
    const convId = (await postInbound(app, { sentAt: at(0) })).json().conversationId;
    await sql`
      INSERT INTO messages (conversation_id, location_id, direction, channel, body, status, sent_at)
      SELECT ${convId}, 'loc_1', 'outbound', 'sms', 'out' || g, 'queued', now() FROM generate_series(1, 12) g`;
    const seen = await collectPages(`/conversations/${convId}/messages?limit=5`, 'before', async () => {});
    expect(new Set(seen).size).toBe(13);
  });

  it('404 for another location or unknown id; 400 for before+after together', async () => {
    const convId = await seedThread(1, at);
    expect((await get(`/conversations/${convId}/messages`, auth('loc_2'))).statusCode).toBe(404);
    expect((await get(`/conversations/${randomUUID()}/messages`)).statusCode).toBe(404);
    expect((await get(`/conversations/${convId}/messages?before=x&after=y`)).statusCode).toBe(400);
  });
});

describe('POST /conversations/:id/read and PATCH /conversations/:id', () => {
  it('read resets unreadCount to 0', async () => {
    const convId = (await postInbound(app)).json().conversationId;
    await postInbound(app);
    const res = await app.inject({ method: 'POST', url: `/conversations/${convId}/read`, headers: auth() });
    expect(res.statusCode).toBe(200);
    expect(res.json().unreadCount).toBe(0);
    expect((await getConversation(convId)).unreadCount).toBe(0);

    // Clients often send a JSON content-type with no body on POST.
    const withHeader = await app.inject({ method: 'POST', url: `/conversations/${convId}/read`, headers: { ...auth(), 'content-type': 'application/json' } });
    expect(withHeader.statusCode).toBe(200);
  });

  it('assigns, unassigns, closes and reopens', async () => {
    const convId = (await postInbound(app)).json().conversationId;
    const patch = (payload: object, headers: object = auth()) =>
      app.inject({ method: 'PATCH', url: `/conversations/${convId}`, headers, payload });

    expect((await patch({ assignedTo: 'agent_7', status: 'closed' })).json()).toMatchObject({ assignedTo: 'agent_7', status: 'closed' });
    expect((await patch({ assignedTo: null })).json()).toMatchObject({ assignedTo: null, status: 'closed' });
    expect((await patch({ status: 'open' })).json()).toMatchObject({ status: 'open' });

    expect((await patch({})).statusCode).toBe(400);
    expect((await patch({ status: 'archived' })).statusCode).toBe(400);
    expect((await patch({ unreadCount: 99 })).statusCode).toBe(400); // only whitelisted fields
    expect((await patch({ status: 'closed' }, auth('loc_2'))).statusCode).toBe(404);
    expect((await app.inject({ method: 'POST', url: `/conversations/${convId}/read`, headers: auth('loc_2') })).statusCode).toBe(404);
  });
});

describe('PATCH /contacts/:id', () => {
  it('links an email to a phone contact so email joins the same conversation; 409 if the email is taken', async () => {
    const convId = (await postInbound(app, { from: phone(1) })).json().conversationId;
    const other = (await postInbound(app, { channel: 'email', from: 'taken@example.com' })).json().conversationId;
    const { contactId } = await getConversation(convId);
    const patch = (payload: object, headers: object = auth()) =>
      app.inject({ method: 'PATCH', url: `/contacts/${contactId}`, headers, payload });

    const res = await patch({ email: 'Rahul@Example.com', name: 'Rahul' });
    expect(res.statusCode).toBe(200);
    expect(res.json()).toMatchObject({ email: 'rahul@example.com', name: 'Rahul' });
    const viaEmail = (await postInbound(app, { channel: 'email', from: 'rahul@example.com' })).json().conversationId;
    expect(viaEmail).toBe(convId);

    expect((await patch({ email: 'taken@example.com' })).statusCode).toBe(409);
    expect((await patch({ phone: 'garbage' })).statusCode).toBe(400);
    expect((await patch({ name: 'x' }, auth('loc_2'))).statusCode).toBe(404);
    expect(other).not.toBe(convId);
  });
});
