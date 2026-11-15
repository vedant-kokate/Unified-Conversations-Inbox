import postgres from 'postgres';
import { config } from './config.js';

// Two-way camelCase <-> snake_case, so rows can be returned as API JSON directly.
export const sql = postgres(config.DATABASE_URL, { max: config.DB_POOL_MAX, transform: postgres.camel, onnotice: () => {} });
export type Sql = typeof sql;
