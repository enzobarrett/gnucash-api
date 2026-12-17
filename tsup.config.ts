import { defineConfig } from 'tsup';

export default defineConfig({
  entry: ['src/server.ts'],
  format: ['cjs'],          // Best format for single-file bundling with mixed dependencies
  target: 'node20',
  outDir: 'dist',
  clean: true,
  sourcemap: true,
  noExternal: [/(.*)/],     // Bundles all dependencies inside dist/server.js
});

