import type { FastifyInstance } from 'fastify';
import { z } from 'zod';
import type { TransactionSql } from 'postgres';
import { sql } from '../db.js';
import { emit } from '../realtime.js';
import type { Message, MessageStatus } from '../types.js';

const StatusBody = z.object({
  providerMessageId: z.string().min(1),
  status: z.enum(['sent', 'delivered', 'read', 'failed']),
  timestamp: z.iso.datetime({ offset: true }).transform((s) => new Date(s)),
});
type StatusInput = z.infer<typeof StatusBody>;

/**
 * Serializes everything touching one providerMessageId, so a callback can't slip in between
 * "worker attaches the id" and "callback finds no message" (the callback-before-save race).
 */
const lockProviderId = (tx: TransactionSql, pid: string) => tx`SELECT pg_advisory_xact_lock(hashtext(${pid}))`;

/** Status callback from a provider. Status only moves forward (status_rank); failed is terminal. */
export async function receiveStatus({ providerMessageId: pid, status, timestamp }: StatusInput) {
  const result = await sql.begin(async (tx) => {
    await lockProviderId(tx, pid);
    const [updated] = await tx<Message[]>`
      UPDATE messages SET status = ${status}
      WHERE provider_message_id = ${pid} AND status_rank(status) < status_rank(${status})
      RETURNING *`;
    if (updated) return { result: 'applied' as const, message: updated };

    const [exists] = await tx`SELECT 1 FROM messages WHERE provider_message_id = ${pid}`;
    if (exists) return { result: 'ignored' as const }; // stale, duplicate, or an inbound message

    // We haven't saved this providerMessageId yet: buffer it; attachProviderId applies it later.
    await tx`
      INSERT INTO pending_status_events (provider_message_id, status, occurred_at)
      VALUES (${pid}, ${status}, ${timestamp}) ON CONFLICT DO NOTHING`;
    return { result: 'buffered' as const };
  });

  if (result.result === 'applied') emit(result.message.locationId, 'message.status_updated', result.message);
  return { result: result.result };
}

/**
 * Called by the send worker once the provider accepted the message: saves the providerMessageId and
 * moves status to the highest of 'sent' and any callbacks buffered before we knew the id.
 */
export async function attachProviderId(messageId: string, pid: string) {
  const [message] = await sql.begin(async (tx) => {
    await lockProviderId(tx, pid);
    return tx<Message[]>`
      WITH pending AS (
        DELETE FROM pending_status_events WHERE provider_message_id = ${pid} RETURNING status
      ), best AS (
        SELECT s FROM (SELECT 'sent' AS s UNION ALL SELECT status FROM pending) x
        ORDER BY status_rank(s) DESC LIMIT 1
      )
      UPDATE messages SET
        provider_message_id = ${pid},
        status = CASE WHEN status_rank(status) < status_rank((SELECT s FROM best)) THEN (SELECT s FROM best) ELSE status END
      WHERE id = ${messageId}
      RETURNING *`;
  });
  if (message) emit(message.locationId, 'message.status_updated', message);
  return message;
}

/** Monotonic status change by our own message id (used by the worker to mark final failure). */
export async function setStatus(messageId: string, status: MessageStatus, lastError?: string) {
  const [message] = await sql<Message[]>`
    UPDATE messages SET status = ${status}, last_error = coalesce(${lastError ?? null}, last_error)
    WHERE id = ${messageId} AND status_rank(status) < status_rank(${status})
    RETURNING *`;
  if (message) emit(message.locationId, 'message.status_updated', message);
  return message;
}

export async function statusRoutes(app: FastifyInstance) {
  app.post('/webhooks/status', async (req) => receiveStatus(StatusBody.parse(req.body)));
}
