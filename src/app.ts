import underPressure from '@fastify/under-pressure';
import Fastify from 'fastify';
import { ZodError } from 'zod';
import { requireAgent } from './auth.js';
import { config } from './config.js';
import { contactRoutes } from './modules/contacts.js';
import { conversationRoutes } from './modules/conversations.js';
import { inboundRoutes } from './modules/inbound.js';
import { outboundRoutes } from './modules/outbound.js';
import { searchRoutes } from './modules/search.js';
import { statusRoutes } from './modules/status.js';
import { sql } from './db.js';
import { attachRealtime } from './realtime.js';
import { redis } from './redis.js';

export function buildApp() {
  const app = Fastify({ logger: { level: config.LOG_LEVEL } });

  // Allow body-less POSTs (e.g. /read) even when clients send Content-Type: application/json.
  const parseJson = app.getDefaultJsonParser('error', 'error');
  app.removeContentTypeParser('application/json');
  app.addContentTypeParser('application/json', { parseAs: 'string' }, (req, body, done) =>
    body === '' ? done(null, undefined) : parseJson(req, body as string, done),
  );

  // Load shedding: when the process is saturated, answer 503 + Retry-After at once instead of letting requests
  // queue for seconds. Providers retry webhooks later; agents' clients can retry. Utilization is the signal that
  // works here: under overload requests wait in the OS socket queues while event-loop delay stays near 0.
  app.register(underPressure, {
    maxEventLoopUtilization: config.MAX_EVENT_LOOP_UTILIZATION,
    eventLoopUtilizationMode: 'interval', // utilization over the last second, not since startup
    maxEventLoopDelay: config.MAX_EVENT_LOOP_DELAY_MS, // a blocked loop (e.g. sync CPU work)
  });

  app.setErrorHandler((err: Error & { statusCode?: number; code?: string }, req, reply) => {
    if (err instanceof ZodError) {
      return reply.code(400).send({ error: 'Bad Request', message: 'Validation failed', issues: err.issues });
    }
    if (err.code === '23505') return reply.code(409).send({ error: 'Conflict: already exists' }); // unique violation
    const status = err.statusCode ?? 500;
    if (status === 503) return reply.code(503).send({ error: 'Service Unavailable: overloaded, retry later' }); // load shed
    if (status >= 500) req.log.error(err);
    return reply.code(status).send({ error: status >= 500 ? 'Internal Server Error' : err.message });
  });

  app.get('/health', async () => ({ ok: true }));
  app.get('/ready', async () => {
    await sql`SELECT 1`;
    await redis.ping();
    return { ok: true };
  });

  app.register(inboundRoutes);
  app.register(statusRoutes);

  // Agent-facing routes: every request carries a token that pins the agent to one location.
  app.register(async (agentApi) => {
    agentApi.decorateRequest('agent');
    agentApi.addHook('onRequest', requireAgent);
    agentApi.register(outboundRoutes);
    agentApi.register(conversationRoutes);
    agentApi.register(contactRoutes);
    agentApi.register(searchRoutes);
  });

  attachRealtime(app);

  return app;
}
