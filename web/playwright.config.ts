import { defineConfig, devices } from '@playwright/test';

const PORT = 4173;

// Uses the locally installed Microsoft Edge (channel 'msedge'): no browser download needed.
// SwiftShader gives headless runs a software WebGL implementation for Sigma.
export default defineConfig({
  testDir: 'e2e',
  fullyParallel: true,
  // Every page renders WebGL in software (SwiftShader) against the on-demand dev server; at
  // the default (half the cores = 8) first loads timed out. 4 is stable and still quick.
  workers: 4,
  reporter: 'list',
  use: {
    ...devices['Desktop Edge'],
    channel: 'msedge',
    baseURL: `http://localhost:${PORT}`,
    launchOptions: { args: ['--use-angle=swiftshader', '--enable-unsafe-swiftshader'] },
  },
  webServer: {
    command: `npx vite --port ${PORT} --strictPort`,
    url: `http://localhost:${PORT}`,
    reuseExistingServer: true,
  },
});
