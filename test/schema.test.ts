import { afterAll, beforeEach, describe, expect, it } from 'vitest';
import { sql } from '../src/db.js';
import { resetDb } from './helpers.js';

beforeEach(resetDb);
afterAll(() => sql.end());

const contact = (loc: string, phone: string | null, email: string | null = null) =>
  sql`INSERT INTO contacts (location_id, phone, email) VALUES (${loc}, ${phone}, ${email}) RETURNING id`;

describe('schema constraints', () => {
  it('phone and email are unique per location, but not across locations', async () => {
    await contact('loc_1', '+919876543210', 'a@b.com');
    await expect(contact('loc_1', '+919876543210')).rejects.toThrow(/contacts_loc_phone/);
    await expect(contact('loc_1', null, 'a@b.com')).rejects.toThrow(/contacts_loc_email/);
    await expect(contact('loc_2', '+919876543210', 'a@b.com')).resolves.toHaveLength(1);
  });

  it('a contact needs a phone or an email', async () => {
    await expect(contact('loc_1', null, null)).rejects.toThrow(/check/i);
  });

  it('one conversation per contact per location; provider_message_id is unique', async () => {
    const [c] = await contact('loc_1', '+919876543210');
    const conv = () =>
      sql`INSERT INTO conversations (location_id, contact_id, last_message_at) VALUES ('loc_1', ${c!.id}, now()) RETURNING id`;
    const [cv] = await conv();
    await expect(conv()).rejects.toThrow(/unique/i);

    const msg = () => sql`INSERT INTO messages (conversation_id, location_id, direction, channel, body, provider_message_id, sent_at)
      VALUES (${cv!.id}, 'loc_1', 'inbound', 'sms', 'hi', 'SM_1', now())`;
    await msg();
    await expect(msg()).rejects.toThrow(/messages_provider_id/);
  });

  it('status_rank orders the lifecycle with failed highest', async () => {
    const [r] = await sql`SELECT status_rank('queued') q, status_rank('sent') s, status_rank('delivered') d,
      status_rank('read') r, status_rank('failed') f`;
    expect([r!.q, r!.s, r!.d, r!.r, r!.f]).toEqual([0, 1, 2, 3, 4]);
  });
});
