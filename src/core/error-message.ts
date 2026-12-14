/** A rejection can be any value, including one with no string conversion. */
export function errorMessage(error: unknown): string {
  try {
    return String(error instanceof Error ? error.message : error);
  } catch {
    return '[unprintable]';
  }
}
