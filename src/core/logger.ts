export interface Logger {
  debug(message: string, context?: Record<string, unknown>): void;
  info(message: string, context?: Record<string, unknown>): void;
  warn(message: string, context?: Record<string, unknown>): void;
  error(message: string, context?: Record<string, unknown>): void;
}

export type LogLevel = 'debug' | 'info' | 'warn' | 'error';

const LEVELS: Record<LogLevel, number> = { debug: 0, info: 1, warn: 2, error: 3 };

/**
 * Logger simples no console. Nível padrão: "info"
 * (ou o valor da variável de ambiente QUEUEPACT_LOG_LEVEL).
 */
export function createConsoleLogger(level?: LogLevel): Logger {
  const configured = level ?? (process.env.QUEUEPACT_LOG_LEVEL as LogLevel | undefined) ?? 'info';
  const min = LEVELS[configured] ?? LEVELS.info;
  const write =
    (lvl: LogLevel, fn: (...args: unknown[]) => void) => (message: string, context?: Record<string, unknown>) => {
      if (LEVELS[lvl] >= min) fn(`[queuepact] ${message}`, context ?? '');
    };
  return {
    debug: write('debug', console.debug),
    info: write('info', console.info),
    warn: write('warn', console.warn),
    error: write('error', console.error),
  };
}

/** Logger padrão do pacote (nível "info"). */
export const consoleLogger: Logger = createConsoleLogger();

export const noopLogger: Logger = {
  debug: () => undefined,
  info: () => undefined,
  warn: () => undefined,
  error: () => undefined,
};
