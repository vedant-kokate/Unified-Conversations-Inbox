import type { FastifyInstance } from 'fastify';
import { z } from 'zod';
import { sql } from '../db.js';
import { notFound } from '../errors.js';
import { normalizeEmail, normalizePhone } from '../lib/normalize.js';
import type { Contact } from '../types.js';

const PatchBody = z
  .object({
    name: z.string().min(1).nullable().optional(),
    phone: z.string().min(1).transform(normalizePhone).optional(),
    email: z.string().min(1).transform(normalizeEmail).optional(),
  })
  .strict()
  .refine((b) => Object.keys(b).length > 0, 'Nothing to update');

export async function contactRoutes(app: FastifyInstance) {
  /** Link a phone/email to an existing contact so messages on that channel join its conversation. 409 if taken. */
  app.patch('/contacts/:id', async (req) => {
    const { id } = z.object({ id: z.uuid() }).parse(req.params);
    const [contact] = await sql<Contact[]>`
      UPDATE contacts SET ${sql(PatchBody.parse(req.body))}
      WHERE id = ${id} AND location_id = ${req.agent.locationId}
      RETURNING *`;
    if (!contact) throw notFound('Contact');
    return contact;
  });
}
