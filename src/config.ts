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
  })
  .parse(process.env);
