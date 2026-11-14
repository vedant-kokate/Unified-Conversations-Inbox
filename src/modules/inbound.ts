import type { FastifyInstance } from 'fastify';
import { z } from 'zod';
import { channelNames, channels } from '../channels.js';
import { sql } from '../db.js';
import { emit } from '../realtime.js';
import type { Conversation, Message } from '../types.js';

export const PREVIEW_LENGTH = 120;

const InboundBody = z.object({
  providerMessageId: z.string().min(1),
  locationId: z.string().min(1),
  channel: z.enum(channelNames),
  from: z.string().min(1),
  to: z.string().min(1), // business address; locationId already identifies the tenant
  body: z.string().min(1),
  sentAt: z.iso.datetime({ offset: true }).transform((s) => new Date(s)),
});
type InboundInput = z.infer<typeof InboundBody>;

export async function receiveInbound(input: InboundInput) {
  const { identity, normalize } = channels[input.channel];
  const value = normalize(input.from);

  const result = await sql.begin(async (tx) => {
    // Find-or-create in one statement each. DO UPDATE (a no-op) instead of DO NOTHING so RETURNING always yields the row.
    const [contact] = await tx<{ id: string }[]>`
      INSERT INTO contacts ${tx({ locationId: input.locationId, [identity]: value })}
      ON CONFLICT (location_id, ${tx(identity)}) WHERE ${tx(identity)} IS NOT NULL
      DO UPDATE SET ${tx(identity)} = EXCLUDED.${tx(identity)}
      RETURNING id`;

    const [conv] = await tx<{ id: string }[]>`
      INSERT INTO conversations (location_id, contact_id, last_message_at)
      VALUES (${input.locationId}, ${contact!.id}, ${input.sentAt})
      ON CONFLICT (location_id, contact_id) DO UPDATE SET location_id = EXCLUDED.location_id
      RETURNING id`;

    // Idempotency: the unique index on provider_message_id decides; a retry inserts nothing.
    const [message] = await tx<Message[]>`
      INSERT INTO messages (conversation_id, location_id, direction, channel, body, provider_message_id, sent_at)
      VALUES (${conv!.id}, ${input.locationId}, 'inbound', ${input.channel}, ${input.body}, ${input.providerMessageId}, ${input.sentAt})
      ON CONFLICT (provider_message_id) WHERE provider_message_id IS NOT NULL DO NOTHING
      RETURNING *`;
    if (!message) {
      const [existing] = await tx<{ id: string; conversationId: string }[]>`
        SELECT id, conversation_id FROM messages WHERE provider_message_id = ${input.providerMessageId}`;
      return { duplicate: true as const, messageId: existing!.id, conversationId: existing!.conversationId };
    }

    // Atomic increment (row lock serializes concurrent webhooks). A late, older message never overwrites the preview.
    const [conversation] = await tx<Conversation[]>`
      UPDATE conversations SET
        unread_count         = unread_count + 1,
        status               = 'open',
        last_message_preview = CASE WHEN ${input.sentAt} >= last_message_at
                                    THEN ${input.body.slice(0, PREVIEW_LENGTH)} ELSE last_message_preview END,
        last_message_at      = GREATEST(last_message_at, ${input.sentAt}),
        updated_at           = now()
      WHERE id = ${conv!.id}
      RETURNING *`;
    return { duplicate: false as const, message, conversation: conversation! };
  });

  if (!result.duplicate) {
    emit(input.locationId, 'message.created', result.message);
    emit(input.locationId, 'conversation.updated', result.conversation);
    return { duplicate: false, messageId: result.message.id, conversationId: result.conversation.id };
  }
  return result;
}

export async function inboundRoutes(app: FastifyInstance) {
  app.post('/webhooks/inbound', async (req) => receiveInbound(InboundBody.parse(req.body)));
}
