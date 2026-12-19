import tailwindcss from "@tailwindcss/vite";
import { defineConfig, loadEnv } from "vite";
import solid from "@solidjs/vite-plugin";

export default defineConfig(({ command, mode, isPreview }) => {
  const env = loadEnv(mode, process.cwd(), "OCHI_");
  const isDevServer = command === "serve" && !isPreview;

  return {
    envPrefix: ["VITE_", "OCHI_"],
    define: isDevServer ? { "import.meta.env.OCHI_HOST": '"/api"' } : {},
    resolve: { tsconfigPaths: true },
    // Turnkey client mode: no index.html and no mount file — the plugin generates
    // the entries around src/App.tsx (wrapped in src/Document.tsx) and `vite build`
    // prerenders the shell into a purely static dist/client.
    plugins: [solid({ start: true, diagnostics: true }), tailwindcss()],
    server: {
      port: 3000,
      // native file events missed edits in this workspace,
      // happened to me once on macos, poll
      watch: { usePolling: true, interval: 1500 },
      proxy: {
        "/api": {
          target: env.OCHI_HOST || "http://localhost:9014",
          changeOrigin: true,
          rewrite: (path) => path.replace(/^\/api\b/, ""),
        },
      },
    },
    build: {
      target: "esnext",
      assetsInlineLimit: 0,
    },
  };
});
