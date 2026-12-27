import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { defineConfig } from 'vitest/config';
import vue from '@vitejs/plugin-vue';

const rootDir = path.dirname(fileURLToPath(import.meta.url));

export default defineConfig({
  root: rootDir,
  plugins: [vue()],
  test: {
    environment: 'node',
    include: ['src/p1/**/*.test.ts'],
    exclude: ['node_modules', 'dist', 'dist-p1'],
    reporters: ['default']
  }
});
