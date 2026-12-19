import type { MessageValidator, Schema, ValidationIssue, ValidationResult } from '../core';
import { instanceToPlain, plainToInstance, type ClassTransformOptions } from 'class-transformer';
import { validate, type ValidationError, type ValidatorOptions } from 'class-validator';

export interface ClassValidatorMessageValidatorOptions {
  /**
   * Opções do class-validator. Padrões:
   * whitelist: true, forbidNonWhitelisted: true, forbidUnknownValues: true.
   */
  validator?: ValidatorOptions;
  /** Opções do class-transformer usadas no plainToInstance. */
  transform?: ClassTransformOptions;
}

export const DEFAULT_VALIDATOR_OPTIONS: Readonly<ValidatorOptions> = Object.freeze({
  whitelist: true,
  forbidNonWhitelisted: true,
  forbidUnknownValues: true,
});

/**
 * Valida payloads usando classes DTO decoradas com class-validator.
 * O JSON recebido é convertido em instância da classe (class-transformer) antes da validação,
 * então @Type, @Transform e datas funcionam normalmente.
 */
export class ClassValidatorMessageValidator implements MessageValidator {
  private readonly validatorOptions: ValidatorOptions;
  private readonly transformOptions: ClassTransformOptions;

  constructor(options: ClassValidatorMessageValidatorOptions = {}) {
    this.validatorOptions = { ...DEFAULT_VALIDATOR_OPTIONS, ...options.validator };
    this.transformOptions = { ...options.transform };
  }

  async validate<T>(schema: Schema<T>, input: unknown): Promise<ValidationResult<T>> {
    if (typeof schema !== 'function') {
      throw new TypeError('ClassValidatorMessageValidator aceita apenas classes DTO como schema');
    }

    if (input === null || typeof input !== 'object' || Array.isArray(input)) {
      return { ok: false, issues: [{ path: '', message: 'O payload deve ser um objeto' }] };
    }

    // Sempre gera uma instância nova: com whitelist, o class-validator remove campos do objeto validado,
    // e isso não pode alterar o objeto que o produtor passou para o publish
    const plain = input instanceof schema ? instanceToPlain(input) : input;
    const instance = plainToInstance(schema, plain, this.transformOptions) as T;

    const errors = await validate(instance as object, this.validatorOptions);
    if (errors.length > 0) {
      return { ok: false, issues: flattenErrors(errors) };
    }
    return { ok: true, value: instance };
  }
}

/** Converte a árvore de erros do class-validator em uma lista plana com caminhos. */
export function flattenErrors(errors: ValidationError[], parentPath = ''): ValidationIssue[] {
  const issues: ValidationIssue[] = [];
  for (const error of errors) {
    const path = parentPath ? `${parentPath}.${error.property}` : error.property;
    for (const [constraint, message] of Object.entries(error.constraints ?? {})) {
      issues.push({ path, constraint, message });
    }
    if (error.children?.length) {
      issues.push(...flattenErrors(error.children, path));
    }
  }
  return issues;
}
