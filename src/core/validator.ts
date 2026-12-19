import type { Schema } from './schema';

export interface ValidationIssue {
  /** Caminho do campo, ex.: "itens.0.quantidade". Vazio para erros no objeto raiz. */
  path: string;
  message: string;
  /** Nome da regra que falhou, quando o validador informa (ex.: "isEmail"). */
  constraint?: string;
}

export type ValidationResult<T> = { ok: true; value: T } | { ok: false; issues: ValidationIssue[] };

/**
 * Ponto de extensão da validação. A implementação padrão usa class-validator
 * (ClassValidatorMessageValidator, exportado na raiz do pacote), mas qualquer biblioteca pode ser plugada aqui.
 */
export interface MessageValidator {
  /**
   * Recebe o payload cru (objeto vindo do JSON ou instância do DTO)
   * e devolve o valor pronto para uso (ex.: instância da classe) ou a lista de problemas.
   */
  validate<T>(schema: Schema<T>, input: unknown): Promise<ValidationResult<T>>;
}
