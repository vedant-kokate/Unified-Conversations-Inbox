import type { FastifyInstance } from 'fastify';
import { z } from 'zod';
import { sql } from '../db.js';
import { notFound } from '../errors.js';
import { decodeCursor, encodeCursor, Limit } from '../lib/cursor.js';
import type { Message } from '../types.js';

const SearchQuery = z.object({ q: z.string().trim().min(1).max(200), limit: Limit, cursor: z.string().optional() });

/** Bonus: full-text search within the agent's location, newest first (keyset-paginated like the other lists). */
export async function searchRoutes(app: FastifyInstance) {
  app.get('/locations/:locationId/messages/search', async (req) => {
    const { locationId } = z.object({ locationId: z.string() }).parse(req.params);
    if (locationId !== req.agent.locationId) throw notFound('Location');
    const q = SearchQuery.parse(req.query);
    const c = q.cursor ? decodeCursor(q.cursor) : null;
    const rows = await sql<Message[]>`
      SELECT id, conversation_id, location_id, direction, channel, body, status, sent_at FROM messages
      WHERE location_id = ${locationId} AND search @@ websearch_to_tsquery('simple', ${q.q})
        ${c ? sql`AND (sent_at, id) < (${c.t}, ${c.id})` : sql``}
      ORDER BY sent_at DESC, id DESC
      LIMIT ${q.limit + 1}`;
    const page = rows.slice(0, q.limit);
    const last = page.at(-1);
    return { data: page, nextCursor: rows.length > q.limit && last ? encodeCursor(last.sentAt, last.id) : null };
  });
}
