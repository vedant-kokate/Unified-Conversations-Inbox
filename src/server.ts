import { buildApp } from './app.js';
import { config } from './config.js';
import { sql } from './db.js';
import { closeQueue, startSendWorker } from './modules/outbound.js';
import { redis } from './redis.js';

const app = buildApp();
const worker = startSendWorker(); // in-process by default; can be split into its own process to scale
await app.listen({ port: config.PORT, host: '0.0.0.0' });

const shutdown = async () => {
  await app.close();
  await worker.close();
  await closeQueue();
  await Promise.all([sql.end(), redis.quit()]);
  process.exit(0);
};
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
