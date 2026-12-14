import { readNudgeIds, type OutboxMessage } from '../runtime/types';

const MAX_BODY_PREVIEW = 500;

export type DecodedMessage =
  | { ok: true; message: OutboxMessage }
  | { ok: false; reason: 'malformed' | 'unknown_version'; body: string };

// Unreadable bodies are rejected and acked: retrying them only burns attempts into the DLQ.
export function decodeMessage(body: unknown): DecodedMessage {
  if (typeof body !== 'object' || body === null) {
    return reject('malformed', body);
  }

  const candidate = body as Record<string, unknown>;

  if (candidate['v'] !== 1) {
    return reject('unknown_version', body);
  }

  if (candidate['type'] === 'nudge') {
    const ids = readNudgeIds(candidate['ids']);
    const versionRedirect = candidate['versionRedirect'];
    if (
      versionRedirect !== undefined &&
      (typeof versionRedirect !== 'number' ||
        !Number.isSafeInteger(versionRedirect) ||
        versionRedirect < 0)
    ) {
      return reject('malformed', body);
    }

    if (ids) {
      return {
        ok: true,
        message: { v: 1, type: 'nudge', ids, ...(versionRedirect ? { versionRedirect } : {}) },
      };
    }

    return reject('malformed', body);
  }

  if (candidate['type'] === 'drain' && typeof candidate['lane'] === 'string') {
    return { ok: true, message: { v: 1, type: 'drain', lane: candidate['lane'] } };
  }

  return reject('malformed', body);
}

function reject(reason: 'malformed' | 'unknown_version', body: unknown): DecodedMessage {
  return { ok: false, reason, body: previewBody(body) };
}

/** Diagnostics only inspect bounded envelope fields, including on the DLQ path. */
export function previewBody(body: unknown) {
  if (typeof body === 'string')
    return JSON.stringify(body.slice(0, MAX_BODY_PREVIEW)).slice(0, MAX_BODY_PREVIEW);
  if (body === null || typeof body === 'number' || typeof body === 'boolean')
    return JSON.stringify(body);
  if (typeof body !== 'object') return `[${typeof body}]`;
  if (Array.isArray(body)) return `[array length=${body.length}]`;

  const envelope = body as Record<string, unknown>;
  const short = (value: unknown) => (typeof value === 'string' ? value.slice(0, 64) : undefined);
  const ids = envelope.ids;
  const sample: (string | undefined)[] = [];
  if (Array.isArray(ids)) {
    for (let index = 0; index < Math.min(ids.length, 5); index++) sample.push(short(ids[index]));
  }
  return JSON.stringify({
    v: typeof envelope.v === 'number' ? envelope.v : short(envelope.v),
    type: short(envelope.type),
    lane: short(envelope.lane),
    idCount: Array.isArray(ids) ? ids.length : undefined,
    ids: Array.isArray(ids) ? sample : undefined,
  }).slice(0, MAX_BODY_PREVIEW);
}
