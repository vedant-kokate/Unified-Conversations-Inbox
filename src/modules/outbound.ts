import { Queue, Worker } from 'bullmq';
import type { FastifyInstance } from 'fastify';
import { z } from 'zod';
import type { Agent } from '../auth.js';
import { channelNames, channels, type ChannelName } from '../channels.js';
import { config } from '../config.js';
import { sql } from '../db.js';
import { HttpError, notFound } from '../errors.js';
import { mockProvider } from '../providers/mock.js';
import { emit } from '../realtime.js';
import { createRedis } from '../redis.js';
import type { Conversation, Message } from '../types.js';
import { PREVIEW_LENGTH } from './inbound.js';
import { attachProviderId, setStatus } from './status.js';

const QUEUE = 'outbound-send';
let queue: Queue | undefined;
const getQueue = () => (queue ??= new Queue(QUEUE, { connection: createRedis() }));

/** Save as queued, update the conversation summary, then hand off to the worker. */
export async function sendMessage(agent: Agent, conversationId: string, channel: ChannelName, body: string) {
  const { identity } = channels[channel];
  const { message, conversation } = await sql.begin(async (tx) => {
    const [target] = await tx<{ address: string | null }[]>`
      SELECT c.${tx(identity)} AS address FROM conversations cv JOIN contacts c ON c.id = cv.contact_id
      WHERE cv.id = ${conversationId} AND cv.location_id = ${agent.locationId}`;
    if (!target) throw notFound('Conversation');
    if (!target.address) throw new HttpError(422, `Contact has no ${identity} to send ${channel} to`);

    const [message] = await tx<Message[]>`
      INSERT INTO messages (conversation_id, location_id, direction, channel, body, status, sent_at)
      VALUES (${conversationId}, ${agent.locationId}, 'outbound', ${channel}, ${body}, 'queued', now())
      RETURNING *`;
    const [conversation] = await tx<Conversation[]>`
      UPDATE conversations SET
        last_message_preview = CASE WHEN ${message!.sentAt} >= last_message_at
                                    THEN ${body.slice(0, PREVIEW_LENGTH)} ELSE last_message_preview END,
        last_message_at      = GREATEST(last_message_at, ${message!.sentAt}),
        updated_at           = now()
      WHERE id = ${conversationId}
      RETURNING *`;
    return { message: message!, conversation: conversation! };
  });

  // jobId = messageId makes enqueueing idempotent.
  await getQueue().add('send', { messageId: message.id }, {
    jobId: message.id,
    attempts: config.SEND_ATTEMPTS,
    backoff: { type: 'exponential', delay: config.SEND_BACKOFF_MS },
    removeOnComplete: true,
    removeOnFail: 1000,
  });
  emit(agent.locationId, 'message.created', message);
  emit(agent.locationId, 'conversation.updated', conversation);
  return message;
}

/** One attempt. Throwing lets BullMQ retry with backoff; on the last attempt the message is marked failed. */
async function processSend(job: { data: { messageId: string }; attemptsMade: number; opts: { attempts?: number } }) {
  const { messageId } = job.data;
  const [m] = await sql<(Message & { phone: string | null; email: string | null })[]>`
    UPDATE messages m SET attempts = attempts + 1
    FROM conversations cv JOIN contacts c ON c.id = cv.contact_id
    WHERE m.id = ${messageId} AND cv.id = m.conversation_id AND m.provider_message_id IS NULL AND m.status = 'queued'
    RETURNING m.*, c.phone, c.email`;
  if (!m) return; // already sent or failed (e.g. a duplicate job)

  try {
    const to = m[channels[m.channel as ChannelName].identity]!;
    const { providerMessageId } = await mockProvider.send(m.channel, to, m.body);
    await attachProviderId(messageId, providerMessageId);
  } catch (err) {
    const error = (err as Error).message;
    const isLastAttempt = job.attemptsMade + 1 >= (job.opts.attempts ?? 1);
    if (isLastAttempt) await setStatus(messageId, 'failed', error);
    else await sql`UPDATE messages SET last_error = ${error} WHERE id = ${messageId}`;
    throw err;
  }
}

export const startSendWorker = () => new Worker(QUEUE, processSend, { connection: createRedis(), concurrency: config.SEND_CONCURRENCY });
export const closeQueue = async () => {
  await queue?.close();
  queue = undefined;
};

const IdParams = z.object({ id: z.uuid() });
const SendBody = z.object({ channel: z.enum(channelNames), body: z.string().trim().min(1).max(4096) });

export async function outboundRoutes(app: FastifyInstance) {
  app.post('/conversations/:id/messages', async (req, reply) => {
    const { id } = IdParams.parse(req.params);
    const { channel, body } = SendBody.parse(req.body);
    return reply.code(202).send(await sendMessage(req.agent, id, channel, body));
  });
}
