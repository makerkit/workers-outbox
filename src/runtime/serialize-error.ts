import { errorMessage } from '../core/error-message';

export interface SerializedError {
  name: string;
  message: string;
  stack?: string;
  code?: string;
  cause?: SerializedError;
}

const MAX_CAUSE_DEPTH = 5;

// Not redacted: events go to operators; only the persisted copy is sanitized.
export function serializeError(error: unknown, depth = 0): SerializedError {
  const message = errorMessage(error);
  try {
    return describeError(error, message, depth);
  } catch {
    // Even a real Error can have throwing getters for stack, cause or other details.
    return { name: 'Error', message };
  }
}

function describeError(error: unknown, message: string, depth: number): SerializedError {
  if (!(error instanceof Error)) {
    return { name: 'NonError', message };
  }

  const { name, stack, cause } = error;
  const serialized: SerializedError = { name: typeof name === 'string' ? name : 'Error', message };

  if (typeof stack === 'string') {
    serialized.stack = stack;
  }

  const code = (error as { code?: unknown }).code;

  if (typeof code === 'string') {
    serialized.code = code;
  }

  if (cause !== undefined && depth + 1 < MAX_CAUSE_DEPTH) {
    serialized.cause = serializeError(cause, depth + 1);
  }

  return serialized;
}
