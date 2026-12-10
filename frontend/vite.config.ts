import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";
import tailwindcss from "@tailwindcss/vite";

export default defineConfig({
  base: "/",
  plugins: [react(), tailwindcss()],
  build: {
    outDir: "../src/haise_hunter/static/app",
    emptyOutDir: true,
    sourcemap: false,
  },
  server: { host: "127.0.0.1" },
});
