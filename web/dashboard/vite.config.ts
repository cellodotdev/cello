/// <reference types="vitest/config" />
import { resolve } from "node:path"
import tailwindcss from "@tailwindcss/vite"
import react from "@vitejs/plugin-react"
import { defineConfig } from "vite"

// DEV ONLY: Tilt passes a ServiceAccount token; the proxy adds it to requests that carry none, so a token pasted on the Sign in page wins (ADR-0014).
const devToken = process.env.CELLO_DEV_TOKEN

// https://vite.dev/config/
export default defineConfig({
  plugins: [react(), tailwindcss()],
  resolve: {
    alias: {
      "@": resolve(import.meta.dirname, "./src"),
    },
  },
  server: {
    port: 35173,
    strictPort: true,
    proxy: {
      "/api/orchestrator": {
        target: "http://localhost:38080",
        changeOrigin: true,
        rewrite: (p) => p.replace(/^\/api\/orchestrator/, ""),
        configure: (proxy) => {
          if (!devToken) return
          proxy.on("proxyReq", (proxyReq, req) => {
            if (!req.headers.authorization) proxyReq.setHeader("Authorization", `Bearer ${devToken}`)
          })
        },
      },
    },
  },
  test: { environment: "jsdom", setupFiles: ["./src/test/setup.ts"] },
})
