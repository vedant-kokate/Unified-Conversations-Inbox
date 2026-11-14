import type { FastifyRequest } from 'fastify';
import jwt from 'jsonwebtoken';
import { z } from 'zod';
import { config } from './config.js';
import { HttpError } from './errors.js';

const Agent = z.object({ agentId: z.string().min(1), locationId: z.string().min(1) });
export type Agent = z.infer<typeof Agent>;

declare module 'fastify' {
  interface FastifyRequest {
    agent: Agent;
  }
}

export const signToken = (agent: Agent) => jwt.sign(agent, config.JWT_SECRET, { expiresIn: '12h' });

/** The agent's location always comes from the signed token, never from client input. */
export function verifyToken(token: string | undefined): Agent {
  try {
    return Agent.parse(jwt.verify(token ?? '', config.JWT_SECRET));
  } catch {
    throw new HttpError(401, 'Unauthorized');
  }
}

export async function requireAgent(req: FastifyRequest) {
  req.agent = verifyToken(req.headers.authorization?.replace(/^Bearer /i, ''));
}
