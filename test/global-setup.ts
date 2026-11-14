import postgres from 'postgres';

// Recreate the test database from scratch and apply migrations once per run.
export default async function setup() {
  const admin = postgres('postgres://inbox:inbox@localhost:5432/postgres', { onnotice: () => {} });
  await admin.unsafe('DROP DATABASE IF EXISTS inbox_test WITH (FORCE)');
  await admin.unsafe('CREATE DATABASE inbox_test');
  await admin.end();

  process.env.DATABASE_URL = 'postgres://inbox:inbox@localhost:5432/inbox_test';
  const { sql } = await import('../src/db.js');
  const { migrate } = await import('../src/migrate.js');
  await migrate(sql);
  await sql.end();

  // Fresh queue state (tests use Redis db 1).
  const { Redis } = await import('ioredis');
  const redis = new Redis('redis://localhost:6380/1');
  await redis.flushdb();
  await redis.quit();
}
