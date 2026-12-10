import { createHash } from 'node:crypto';
import { requireEvidence } from '../errors.js';

// Emits JSON byte-for-byte identical to JSON.stringify for the plain JSON
// values used by reports, but streams fragments into a hash so a full report
// string never has to live in memory at once.
function writeValue(hasher, value) {
  if (value === null) {
    hasher.raw('null');
    return;
  }
  const type = typeof value;
  if (type === 'string') {
    hasher.raw(JSON.stringify(value));
    return;
  }
  if (type === 'number') {
    requireEvidence(Number.isFinite(value), 'REPORT_SIZE', 'Report contains a non-finite number');
    hasher.raw(JSON.stringify(value));
    return;
  }
  if (type === 'boolean') {
    hasher.raw(value ? 'true' : 'false');
    return;
  }
  if (type === 'bigint') {
    requireEvidence(false, 'REPORT_SIZE', 'Report values must be serialized before hashing');
  }
  if (Array.isArray(value)) {
    hasher.raw('[');
    for (let i = 0; i < value.length; i += 1) {
      if (i > 0) hasher.raw(',');
      writeValue(hasher, value[i]);
    }
    hasher.raw(']');
    return;
  }
  hasher.raw('{');
  const keys = Object.keys(value);
  for (let i = 0; i < keys.length; i += 1) {
    if (i > 0) hasher.raw(',');
    hasher.raw(JSON.stringify(keys[i]));
    hasher.raw(':');
    writeValue(hasher, value[keys[i]]);
  }
  hasher.raw('}');
}

export class CanonicalHasher {
  #hash = createHash('sha256');
  #bytes = 0;
  #digest = null;

  raw(text) {
    requireEvidence(this.#digest === null, 'REPORT_SIZE', 'Canonical hash was already finalized');
    const bytes = Buffer.from(text, 'utf8');
    this.#hash.update(bytes);
    this.#bytes += bytes.length;
  }

  value(value) {
    writeValue(this, value);
  }

  get bytes() {
    return this.#bytes;
  }

  digest() {
    if (this.#digest === null) this.#digest = this.#hash.digest('hex');
    return this.#digest;
  }
}

// Mirrors the fixed key order produced by analyze()/projectMetrics():
// { workload, evidence, mappings, calls, diagnostics, lanes,
//   counts, coverage, metrics }
export async function hashReport(hasher, {
  workload, evidence, mappings, calls, diagnostics, lanes, counts, coverage, metrics,
}) {
  hasher.raw('{"workload":');
  hasher.value(workload);
  hasher.raw(',"evidence":');
  hasher.value(evidence);
  hasher.raw(',"mappings":');
  await streamRows(hasher, mappings);
  hasher.raw(',"calls":');
  await streamRows(hasher, calls);
  hasher.raw(',"diagnostics":');
  await streamRows(hasher, diagnostics);
  hasher.raw(',"lanes":');
  hasher.value(lanes);
  hasher.raw(',"counts":');
  hasher.value(counts);
  hasher.raw(',"coverage":');
  hasher.value(coverage);
  hasher.raw(',"metrics":');
  await streamRows(hasher, metrics);
  hasher.raw('}');
  hasher.raw('\n');
}

async function streamRows(hasher, rows) {
  hasher.raw('[');
  let first = true;
  for await (const row of rows) {
    if (!first) hasher.raw(',');
    first = false;
    hasher.value(row);
  }
  hasher.raw(']');
}
