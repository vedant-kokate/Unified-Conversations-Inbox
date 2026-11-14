import { describe, expect, it } from 'vitest';
import { auth, postInbound, useApp } from './helpers.js';

const app = useApp();
const search = (q: string, extra = '', headers: object = auth()) =>
  app.inject({ method: 'GET', url: `/locations/loc_1/messages/search?q=${encodeURIComponent(q)}${extra}`, headers });

describe('(bonus) GET /locations/:locationId/messages/search', () => {
  it('finds matching messages in the agent location only, newest first, with pagination', async () => {
    for (let i = 0; i < 5; i++) {
      await postInbound(app, { body: `Is the offer ${i} still valid?`, sentAt: new Date(Date.UTC(2026, 9, 28, 10, i)).toISOString() });
    }
    await postInbound(app, { body: 'What are your hours?' });
    await postInbound(app, { locationId: 'loc_2', body: 'Offer for another tenant' });

    const page1 = (await search('OFFER', '&limit=3')).json();
    expect(page1.data.map((m: { body: string }) => m.body)).toEqual(['Is the offer 4 still valid?', 'Is the offer 3 still valid?', 'Is the offer 2 still valid?']);
    const page2 = (await search('offer', `&limit=3&cursor=${page1.nextCursor}`)).json();
    expect(page2.data).toHaveLength(2);
    expect(page2.nextCursor).toBeNull();

    expect((await search('"still valid" -offer')).json().data).toEqual([]); // websearch syntax
    expect((await search('pizza')).json().data).toEqual([]);
  });

  it('validates input and location', async () => {
    expect((await search('   ')).statusCode).toBe(400);
    expect((await app.inject({ method: 'GET', url: '/locations/loc_2/messages/search?q=offer', headers: auth() })).statusCode).toBe(404);
  });
});
