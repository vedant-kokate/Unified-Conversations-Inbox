import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    globalSetup: './test/global-setup.ts',
    fileParallelism: false, // test files share one database
    testTimeout: 20_000,
    hookTimeout: 20_000,
    env: {
      DATABASE_URL: 'postgres://inbox:inbox@localhost:5432/inbox_test',
      REDIS_URL: 'redis://localhost:6380/1',
      LOG_LEVEL: 'silent',
      SEND_BACKOFF_MS: '10',
    },
  },
});
