import { defineConfig } from '@rstest/core';
import { pluginReact } from '@rsbuild/plugin-react';

// Compile .tsx with the automatic JSX runtime, matching rsbuild.config.ts.
export default defineConfig({
  testEnvironment: 'jsdom',
  plugins: [pluginReact()],
  coverage: {
    // Off for `pnpm run test`; `pnpm run test:coverage` turns it on.
    enabled: false,
    // Measure all of src, not just the files the tests import, so the number reflects the whole UI.
    include: ['src/**/*.{js,jsx,ts,tsx}'],
    // Paths relative to the repo root (`osprey_ui/src/...`) so they match repo paths in Codecov.
    reporters: ['text-summary', ['lcov', { projectRoot: '..' }]],
  },
});
