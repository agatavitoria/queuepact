// eslint-disable-next-line @typescript-eslint/no-explicit-any
export type ClassConstructor<T> = new (...args: any[]) => T;

/**
 * Schema de uma mensagem. Pode ser uma classe DTO (class-validator) ou um schema
 * de outra biblioteca que exponha o tipo de saída em `_output` (ex.: zod).
 * Quem interpreta o schema é o MessageValidator configurado.
 */
export type Schema<T> = ClassConstructor<T> | { readonly _output: T };
