/**
 * Qualquer coisa que execute SQL com parâmetros posicionais ($1, $2...) e devolva `rows`.
 * Compatível com pg (Pool, Client, PoolClient), PGlite, postgres.js via adaptador, e com
 * o client de transação que você já usa no serviço.
 */
export interface SqlExecutor {
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  query<R = any>(sql: string, params?: unknown[]): Promise<{ rows: R[] }>;
}

const IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$/;

/** Valida nomes de tabela configuráveis (eles entram direto no SQL). Aceita "tabela" ou "schema.tabela". */
export function assertIdentifier(name: string): string {
  if (!IDENTIFIER.test(name)) {
    throw new Error(`Nome de tabela inválido: "${name}". Use letras, números e _ (opcionalmente "schema.tabela").`);
  }
  return name;
}

/** Nome sem o schema, para nomear índices. */
export function baseName(table: string): string {
  return table.includes('.') ? table.split('.')[1] : table;
}

/** Expressão SQL "agora + N milissegundos" para o parâmetro indicado. */
export function nowPlusMs(param: string): string {
  return `now() + make_interval(secs => ${param}::double precision / 1000)`;
}
