import { resolve } from 'node:path';
import { defineConfig } from 'vitest/config';

export default defineConfig({
  resolve: {
    // Os testes importam pelos mesmos caminhos públicos que quem usa o pacote ("queuepact", "queuepact/sqs"...),
    // apontando direto para o código-fonte (sem precisar buildar antes)
    alias: [
      { find: /^queuepact$/, replacement: resolve(__dirname, 'src/index.ts') },
      { find: /^queuepact\/(.+)$/, replacement: resolve(__dirname, 'src/$1/index.ts') },
    ],
  },
  test: {
    include: ['test/**/*.test.ts'],
    setupFiles: ['reflect-metadata'],
    testTimeout: 15_000,
  },
});
