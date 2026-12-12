import type { HTTPResult } from './httpUtils';

/**
 * Whether a failed batch response was refused because the request was too
 * large, rather than because of anything in a call. The server can refuse a
 * batch by its item count or the adapter by the request's body or URL size,
 * and splitting it is how the client keeps its calls.
 */
export function isBatchSizeError(result: HTTPResult): boolean {
  const status = result.meta.response.status;
  if (status === 413 || status === 414) {
    return true;
  }

  const json = result.json;
  if (!('error' in json)) {
    return false;
  }
  if (json.error.message === 'Batch call exceeds maximum size') {
    return true;
  }
  if (json.error.message === 'PAYLOAD_TOO_LARGE') {
    return true;
  }
  const data = json.error.data as unknown;
  return (
    typeof data === 'object' &&
    data !== null &&
    'code' in data &&
    data.code === 'PAYLOAD_TOO_LARGE'
  );
}

/**
 * Split a batch in half. A batch of one item can't be split, so nothing is
 * returned: that call has to fail or fit on its own.
 */
export function splitBatch<T>(
  items: readonly T[],
  getWeight: (item: T) => number,
): [T[], T[]] | null {
  if (items.length < 2) {
    return null;
  }

  let total = 0;
  const weights = items.map((item) => {
    const weight = getWeight(item);
    const safeWeight = Number.isFinite(weight) && weight > 0 ? weight : 1;
    total += safeWeight;
    return safeWeight;
  });

  let middle = 1;
  let filled = 0;
  for (let index = 0; index < weights.length - 1; index++) {
    const weight = weights[index];
    if (weight === undefined) {
      break;
    }
    filled += weight;
    middle = index + 1;
    if (filled >= total / 2) {
      break;
    }
  }
  return [items.slice(0, middle), items.slice(middle)];
}

/** A rough size for splitting a batch evenly, in serialized characters. */
export function operationWeight(op: { path: string; input: unknown }): number {
  let inputSize = 1;
  try {
    inputSize = JSON.stringify(op.input ?? null).length;
  } catch {
    // The request itself reports a serialization error.
  }
  return op.path.length + inputSize + 'input=,&'.length + 1;
}

/** The number of UTF-8 bytes a string takes, as its request body does. */
export function utf8ByteLength(value: string): number {
  let bytes = 0;
  for (let index = 0; index < value.length; index++) {
    const code = value.charCodeAt(index);
    if (code < 0x80) {
      bytes += 1;
    } else if (code < 0x800) {
      bytes += 2;
    } else if (code >= 0xd800 && code <= 0xdbff) {
      // A surrogate pair is one four-byte character.
      bytes += 4;
      index++;
    } else {
      bytes += 3;
    }
  }
  return bytes;
}
