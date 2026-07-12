import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// During `npm run dev`, proxy API calls to the Flask backend on :8777 so the
// React dev server (default :5173) can hit /api/* without CORS.
export default defineConfig({
  plugins: [react()],
  server: {
    proxy: {
      "/api": "http://127.0.0.1:8777",
    },
  },
  build: {
    outDir: "dist",
    emptyOutDir: true,
  },
});
