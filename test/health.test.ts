import { describe, expect, it } from 'vitest';
import { useApp } from './helpers.js';

const app = useApp();

describe('health', () => {
  it('GET /health is live', async () => {
    expect((await app.inject({ url: '/health' })).statusCode).toBe(200);
  });

  it('GET /ready checks Postgres and Redis', async () => {
    const res = await app.inject({ url: '/ready' });
    expect(res.statusCode).toBe(200);
    expect(res.json()).toEqual({ ok: true });
  });
});
