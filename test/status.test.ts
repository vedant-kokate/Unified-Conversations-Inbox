import { describe, expect, it } from 'vitest';
import { sql } from '../src/db.js';
import { attachProviderId } from '../src/modules/status.js';
import { insertOutbound, messageStatus, postInbound, postStatus, useApp } from './helpers.js';

const app = useApp();

const permutations = <T>(xs: T[]): T[][] =>
  xs.length <= 1 ? [xs] : xs.flatMap((x, i) => permutations([...xs.slice(0, i), ...xs.slice(i + 1)]).map((p) => [x, ...p]));

describe('POST /webhooks/status', () => {
  it('applies the normal lifecycle in order', async () => {
    const id = await insertOutbound(app, 'WA_1');
    for (const s of ['sent', 'delivered', 'read']) {
      expect((await postStatus(app, 'WA_1', s)).json()).toEqual({ result: 'applied' });
    }
    expect(await messageStatus(id)).toBe('read');
  });

  it('[W2] out-of-order callbacks never move status backwards (delivered before sent)', async () => {
    const id = await insertOutbound(app, 'WA_1');
    await postStatus(app, 'WA_1', 'delivered');
    expect((await postStatus(app, 'WA_1', 'sent')).json()).toEqual({ result: 'ignored' });
    expect(await messageStatus(id)).toBe('delivered');
  });

  it('[W2] every ordering of sent/delivered/read ends at read', async () => {
    for (const [i, order] of permutations(['sent', 'delivered', 'read']).entries()) {
      const id = await insertOutbound(app, `WA_p${i}`);
      for (const s of order) await postStatus(app, `WA_p${i}`, s);
      expect(await messageStatus(id), order.join(' -> ')).toBe('read');
    }
  });

  it('[W2] parallel out-of-order callbacks still end at the highest status', async () => {
    const id = await insertOutbound(app, 'WA_par');
    await Promise.all(['read', 'sent', 'delivered', 'sent', 'read'].map((s) => postStatus(app, 'WA_par', s)));
    expect(await messageStatus(id)).toBe('read');
  });

  it('failed can happen at any point and is terminal', async () => {
    const a = await insertOutbound(app, 'WA_a');
    await postStatus(app, 'WA_a', 'read');
    await postStatus(app, 'WA_a', 'failed');
    expect(await messageStatus(a)).toBe('failed');

    const b = await insertOutbound(app, 'WA_b');
    await postStatus(app, 'WA_b', 'failed');
    await postStatus(app, 'WA_b', 'delivered');
    expect(await messageStatus(b)).toBe('failed');
  });

  it('ignores callbacks for inbound messages', async () => {
    await postInbound(app, { providerMessageId: 'SM_in' });
    expect((await postStatus(app, 'SM_in', 'delivered')).json()).toEqual({ result: 'ignored' });
    const [m] = await sql`SELECT status FROM messages WHERE provider_message_id = 'SM_in'`;
    expect(m!.status).toBeNull();
  });

  it('a callback that arrives before the message is saved is buffered, then applied when the id is attached', async () => {
    const id = await insertOutbound(app, null); // worker hasn't saved the provider id yet
    const res = await postStatus(app, 'WA_early', 'delivered');
    expect(res.statusCode).toBe(200);
    expect(res.json()).toEqual({ result: 'buffered' });

    await attachProviderId(id, 'WA_early');
    expect(await messageStatus(id)).toBe('delivered'); // not downgraded to 'sent'
    expect(await sql`SELECT * FROM pending_status_events`).toHaveLength(0);
  });

  it('race: callback and attachProviderId running concurrently never lose the callback', async () => {
    for (let i = 0; i < 20; i++) {
      const id = await insertOutbound(app, null);
      await Promise.all([postStatus(app, `WA_race${i}`, 'delivered'), attachProviderId(id, `WA_race${i}`)]);
      expect(await messageStatus(id)).toBe('delivered');
    }
    expect(await sql`SELECT * FROM pending_status_events`).toHaveLength(0);
  });

  it('rejects invalid payloads with 400', async () => {
    expect((await postStatus(app, 'WA_1', 'exploded')).statusCode).toBe(400);
    expect((await postStatus(app, '', 'sent')).statusCode).toBe(400);
  });
});
