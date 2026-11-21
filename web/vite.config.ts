import tailwindcss from '@tailwindcss/vite';
import react from '@vitejs/plugin-react';
import { defineConfig } from 'vitest/config';

// Sigma + graphology are split into their own chunk automatically, because GraphCanvas is
// loaded with a dynamic import() (React.lazy). The page shell paints before they download.
export default defineConfig({
  plugins: [react(), tailwindcss()],
  build: { target: 'es2022' },
  test: { environment: 'node', include: ['src/**/*.test.ts'] },
});
