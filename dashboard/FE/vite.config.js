import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

export default defineConfig({
  plugins: [react()],
  server: {
    // 3000 is taken by Grafana in the real-time stack
    port: 5173,
    open: false,
    proxy: {
      '/api': process.env.DASHBOARD_API_URL || 'http://localhost:8000',
    },
  },
});
