/// <reference types="vitest/config" />
import { rmSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { defineConfig, type Plugin } from 'vite'
import react from '@vitejs/plugin-react'

const outDir = fileURLToPath(new URL('../internal/console/ui/dist', import.meta.url))

// The build writes into dist/, whose committed placeholder index.html must
// survive a clean checkout, so the directory is not emptied; only the
// previous build's assets/ are removed.
function clearAssets(): Plugin {
  return {
    name: 'runnel-clear-assets',
    apply: 'build',
    buildStart() {
      rmSync(`${outDir}/assets`, { recursive: true, force: true })
    },
  }
}

// The dev server sends /api to the `runnel console` local proxy, whose
// port (it picks a free one) is given as RUNNEL_CONSOLE_PORT.
const consolePort = process.env.RUNNEL_CONSOLE_PORT

export default defineConfig({
  base: './',
  plugins: [react(), clearAssets()],
  build: {
    outDir,
    emptyOutDir: false,
    // Nothing is inlined as a data: URL: the CSP's font-src is 'self' only.
    assetsInlineLimit: 0,
    sourcemap: false,
  },
  server: {
    proxy: consolePort ? { '/api': { target: `http://127.0.0.1:${consolePort}`, changeOrigin: true } } : undefined,
  },
  test: {
    environment: 'jsdom',
    setupFiles: ['./src/test/setup.ts'],
    globals: false,
  },
})
