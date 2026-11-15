import { z } from 'zod';

export const config = z
  .object({
    PORT: z.coerce.number().default(3000),
    LOG_LEVEL: z.string().default('info'),
    DATABASE_URL: z.string().default('postgres://inbox:inbox@localhost:5432/inbox'),
    REDIS_URL: z.string().default('redis://localhost:6380'),
    JWT_SECRET: z.string().default('dev-secret'),
    DEFAULT_COUNTRY: z.string().default('IN'),
    PROVIDER_FAILURE_RATE: z.coerce.number().min(0).max(1).default(0.2),
    SEND_ATTEMPTS: z.coerce.number().int().min(1).default(3),
    SEND_BACKOFF_MS: z.coerce.number().int().min(0).default(1000),
    SEND_CONCURRENCY: z.coerce.number().int().min(1).default(10),
    // Load shedding thresholds (0 = off): busy share of the last second, and event-loop lag.
    MAX_EVENT_LOOP_UTILIZATION: z.coerce.number().min(0).max(1).default(0.9),
    MAX_EVENT_LOOP_DELAY_MS: z.coerce.number().int().min(0).default(1000),
    DB_POOL_MAX: z.coerce.number().int().min(1).default(10),
    // When set, the mock provider pushes status webhooks to this base URL (like Twilio would). Off in tests.
    MOCK_CALLBACK_URL: z.url().optional(),
    MOCK_LATENCY_MS: z.coerce.number().int().min(0).default(0), // simulated provider API response time (random 0..N)
    MOCK_CALLBACK_MAX_DELAY_MS: z.coerce.number().int().min(0).default(3000),
  })
  .parse(process.env);
