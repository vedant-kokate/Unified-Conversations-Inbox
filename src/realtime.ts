import { createAdapter } from '@socket.io/redis-adapter';
import type { FastifyInstance } from 'fastify';
import { Server } from 'socket.io';
import { z } from 'zod';
import { verifyToken, type Agent } from './auth.js';
import { createRedis } from './redis.js';

let io: Server | undefined;

export const room = (locationId: string) => `location:${locationId}`;

/** Push an event to every agent connected to this location, on any server instance (Redis adapter). */
export function emit(locationId: string, event: string, payload: unknown) {
  io?.to(room(locationId)).emit(event, payload);
}

const Typing = z.object({ conversationId: z.uuid(), isTyping: z.boolean() });

export function attachRealtime(app: FastifyInstance) {
  const pub = createRedis();
  const sub = pub.duplicate();
  const server = new Server(app.server, { adapter: createAdapter(pub, sub), cors: { origin: '*' } });

  // The room comes from the signed token, so an agent can only ever join their own location.
  server.use((socket, next) => {
    try {
      socket.data.agent = verifyToken(socket.handshake.auth?.token);
      next();
    } catch {
      next(new Error('Unauthorized'));
    }
  });

  server.on('connection', (socket) => {
    const { agentId, locationId } = socket.data.agent as Agent;
    socket.join(room(locationId));

    // Bonus: typing indicators, relayed to the other agents of the same location.
    socket.on('typing', (payload) => {
      const parsed = Typing.safeParse(payload);
      if (parsed.success) socket.to(room(locationId)).emit('typing', { ...parsed.data, agentId });
    });
  });

  io = server;
  app.addHook('preClose', async () => {
    if (io === server) io = undefined;
    server.disconnectSockets(true);
    await Promise.all([pub.quit(), sub.quit()]);
  });
}
