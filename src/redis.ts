import { Redis } from 'ioredis';
import { config } from './config.js';

// BullMQ requires maxRetriesPerRequest: null on its connections.
export const createRedis = () => new Redis(config.REDIS_URL, { maxRetriesPerRequest: null });
export const redis = createRedis();
