import type { FastifyInstance } from 'fastify';
import { z } from 'zod';
import type { Agent } from '../auth.js';
import { sql } from '../db.js';
import { notFound } from '../errors.js';
import { decodeCursor, encodeCursor, Limit } from '../lib/cursor.js';
import { emit } from '../realtime.js';
import type { Conversation, Message } from '../types.js';

const IdParams = z.object({ id: z.uuid() });

const ListQuery = z.object({
  status: z.enum(['open', 'closed']).optional(),
  assignedTo: z.string().min(1).optional(),
  limit: Limit,
  cursor: z.string().optional(),
});

const MessagesQuery = z
  .object({ limit: Limit, before: z.string().optional(), after: z.string().optional() })
  .refine((q) => !(q.before && q.after), 'Use either before or after, not both');

const PatchBody = z
  .object({ assignedTo: z.string().min(1).nullable().optional(), status: z.enum(['open', 'closed']).optional() })
  .strict()
  .refine((b) => Object.keys(b).length > 0, 'Nothing to update');

/** Inbox: newest activity first. Keyset on (last_message_at, id) => no duplicates/skips between pages. */
async function listConversations(locationId: string, q: z.infer<typeof ListQuery>) {
  const c = q.cursor ? decodeCursor(q.cursor) : null;
  const rows = await sql<(Conversation & { contact: object })[]>`
    SELECT cv.*, json_build_object('id', ct.id, 'name', ct.name, 'phone', ct.phone, 'email', ct.email) AS contact
    FROM conversations cv JOIN contacts ct ON ct.id = cv.contact_id
    WHERE cv.location_id = ${locationId}
      ${q.status ? sql`AND cv.status = ${q.status}` : sql``}
      ${q.assignedTo ? sql`AND cv.assigned_to = ${q.assignedTo}` : sql``}
      ${c ? sql`AND (cv.last_message_at, cv.id) < (${c.t}, ${c.id})` : sql``}
    ORDER BY cv.last_message_at DESC, cv.id DESC
    LIMIT ${q.limit + 1}`;
  const page = rows.slice(0, q.limit);
  const last = page.at(-1);
  return { data: page, nextCursor: rows.length > q.limit && last ? encodeCursor(last.lastMessageAt, last.id) : null };
}

/**
 * Thread, always returned in chronological order. Default: the latest page.
 * before=<cursor> pages to older messages, after=<cursor> to newer; nextCursor continues in the same direction.
 */
async function listMessages(conversationId: string, q: z.infer<typeof MessagesQuery>) {
  const newer = Boolean(q.after);
  const raw = q.after ?? q.before;
  const c = raw ? decodeCursor(raw) : null;
  const dir = sql.unsafe(newer ? 'ASC' : 'DESC');
  const rows = await sql<Message[]>`
    SELECT * FROM messages
    WHERE conversation_id = ${conversationId}
      ${c ? (newer ? sql`AND (sent_at, id) > (${c.t}, ${c.id})` : sql`AND (sent_at, id) < (${c.t}, ${c.id})`) : sql``}
    ORDER BY sent_at ${dir}, id ${dir}
    LIMIT ${q.limit + 1}`;
  const page = rows.slice(0, q.limit);
  const edge = page.at(-1); // furthest row in the direction of travel
  return {
    data: newer ? page : page.reverse(),
    nextCursor: rows.length > q.limit && edge ? encodeCursor(edge.sentAt, edge.id) : null,
  };
}

async function updateConversation(agent: Agent, id: string, set: Record<string, unknown>) {
  const [conversation] = await sql<Conversation[]>`
    UPDATE conversations SET ${sql(set)}, updated_at = now()
    WHERE id = ${id} AND location_id = ${agent.locationId}
    RETURNING *`;
  if (!conversation) throw notFound('Conversation');
  emit(agent.locationId, 'conversation.updated', conversation);
  return conversation;
}

export async function conversationRoutes(app: FastifyInstance) {
  app.get('/locations/:locationId/conversations', async (req) => {
    const { locationId } = z.object({ locationId: z.string() }).parse(req.params);
    if (locationId !== req.agent.locationId) throw notFound('Location'); // 404, not 403: don't leak existence
    return listConversations(locationId, ListQuery.parse(req.query));
  });

  app.get('/conversations/:id/messages', async (req) => {
    const { id } = IdParams.parse(req.params);
    const query = MessagesQuery.parse(req.query);
    const [owned] = await sql`SELECT 1 FROM conversations WHERE id = ${id} AND location_id = ${req.agent.locationId}`;
    if (!owned) throw notFound('Conversation');
    return listMessages(id, query);
  });

  app.post('/conversations/:id/read', async (req) =>
    updateConversation(req.agent, IdParams.parse(req.params).id, { unreadCount: 0 }),
  );

  app.patch('/conversations/:id', async (req) =>
    updateConversation(req.agent, IdParams.parse(req.params).id, PatchBody.parse(req.body)),
  );
}
