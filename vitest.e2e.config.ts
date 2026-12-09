import { defineConfig } from 'vitest/config';

/**
 * End-to-end suite: drives a real Kafka Connect + Debezium + PostgreSQL stack
 * started by `npm run e2e:up` (examples/docker-compose.yml).
 */
export default defineConfig({
  test: {
    include: ['test/e2e/**/*.test.ts'],
    environment: 'node',
    testTimeout: 240_000,
    hookTimeout: 240_000,
    fileParallelism: false,
    sequence: { concurrent: false },
  },
});
