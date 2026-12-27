import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { defineConfig } from 'vite';
import vue from '@vitejs/plugin-vue';

const rootDir = path.dirname(fileURLToPath(import.meta.url));

export default defineConfig({
  base: '/p1/',
  publicDir: false,
  plugins: [vue()],
  build: {
    outDir: 'dist-p1',
    emptyOutDir: true,
    sourcemap: false,
    rolldownOptions: {
      input: path.resolve(rootDir, 'p1.html')
    }
  },
  server: {
    host: '127.0.0.1',
    port: 15173,
    strictPort: true,
    open: false,
    proxy: {
      '/api': {
        target: 'http://127.0.0.1:18087',
        changeOrigin: true,
        configure: proxy => {
          proxy.on('proxyReq', proxyReq => {
            proxyReq.setHeader('Host', '127.0.0.1:18087');
          });
        }
      }
    }
  }
});
