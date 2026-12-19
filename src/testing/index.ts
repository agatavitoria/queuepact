/**
 * Ferramentas para testar serviços que usam o pacote, sem SQS nem Docker.
 * Não use em produção: as mensagens ficam só na memória do processo.
 */
export { InMemoryTransport, type InMemoryTransportOptions, type StoredMessage } from './in-memory-transport';
export { InMemoryIdempotencyStore } from '../core';
