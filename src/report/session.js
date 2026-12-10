import { createHash } from 'node:crypto';
import { mkdir, open, rename } from 'node:fs/promises';
import { join } from 'node:path';
import { SHA256 } from '../capture/wire.js';
import { requireEvidence } from '../errors.js';
import { ARCHIVE_FORMAT_V2, MAX_REPORT_BYTES } from './envelope.js';
import { PartReader } from './spill.js';

const PART_NAMES = ['calls', 'diagnostics', 'mappings'];

function compactArtifacts(mappingRows) {
  const byDigest = new Map();
  for (const record of mappingRows) {
    if (!byDigest.has(record.digest)) {
      byDigest.set(record.digest, {
        digest: record.digest,
        component: record.component,
        size: record.artifactSize,
        instances: 0,
      });
    }
    byDigest.get(record.digest).instances += 1;
  }
  return [...byDigest.values()].sort((left, right) =>
    left.digest < right.digest ? -1 : left.digest > right.digest ? 1 : 0);
}

// The seal binds every manifest field and every part digest so tampering with
// either the summary or the detail rows is detected on open.
function sealManifest(manifest, partDigests) {
  const hasher = createHash('sha256');
  hasher.update(ARCHIVE_FORMAT_V2);
  hasher.update(JSON.stringify(manifest));
  for (const name of PART_NAMES) {
    hasher.update(name);
    hasher.update(partDigests[name]);
  }
  return hasher.digest('hex');
}

function validateManifestShape(manifest, session) {
  requireEvidence(
    manifest?.format === ARCHIVE_FORMAT_V2
      && typeof manifest.digest === 'string' && SHA256.test(manifest.digest)
      && manifest.evidence?.session === session
      && typeof manifest.workload === 'string'
      && Number.isSafeInteger(manifest.reportBytes) && manifest.reportBytes < MAX_REPORT_BYTES
      && typeof manifest.seal === 'string' && SHA256.test(manifest.seal)
      && Array.isArray(manifest.parts) && manifest.parts.length === PART_NAMES.length
      && manifest.parts.every(part => PART_NAMES.includes(part.name)
        && SHA256.test(part.digest) && Number.isSafeInteger(part.rows)
        && Number.isSafeInteger(part.dataBytes)),
    'ARCHIVE_FORMAT', 'Invalid session manifest or session mismatch',
  );
  const names = manifest.parts.map(part => part.name).sort();
  requireEvidence(
    JSON.stringify(names) === JSON.stringify([...PART_NAMES].sort()),
    'ARCHIVE_FORMAT', 'Session manifest is missing parts',
  );
}

export class SessionArchive {
  #dir;
  #manifest;
  #readers = new Map();
  #verified = false;

  constructor(dir, manifest) {
    this.#dir = dir;
    this.#manifest = manifest;
  }

  get format() {
    return 2;
  }

  get digest() {
    return this.#manifest.digest;
  }

  get session() {
    return this.#manifest.evidence.session;
  }

  // A compact, allocation-light view used by show/compare/audit summaries.
  get report() {
    return {
      workload: this.#manifest.workload,
      evidence: this.#manifest.evidence,
      counts: this.#manifest.counts,
      coverage: this.#manifest.coverage,
      lanes: this.#manifest.lanes,
      metrics: this.#manifest.metrics,
      artifacts: this.#manifest.artifacts,
      mappingCount: this.#manifest.mappingCount,
      reportBytes: this.#manifest.reportBytes,
    };
  }

  static async open(dir, session) {
    const manifestPath = join(dir, 'manifest.json');
    let raw;
    try {
      raw = await readBounded(manifestPath);
    } catch (error) {
      if (error.code === 'ENOENT') throw error;
      requireEvidence(false, 'ARCHIVE_FORMAT', 'Cannot read session manifest');
    }
    let manifest;
    try {
      manifest = JSON.parse(raw.toString('utf8'));
    } catch {
      requireEvidence(false, 'ARCHIVE_FORMAT', 'Cannot decode session manifest as UTF-8 JSON');
    }
    validateManifestShape(manifest, session);
    const partDigests = Object.fromEntries(manifest.parts.map(part => [part.name, part.digest]));
    requireEvidence(
      manifest.seal === sealManifest(stripSeal(manifest), partDigests),
      'ARCHIVE_DIGEST', 'Session manifest failed its integrity check',
    );
    return new SessionArchive(dir, manifest);
  }

  // Seals a session directory whose parts have already been published into it.
  static async create({ dir, reportMeta, metrics, digest, reportBytes, parts }) {
    const partMetas = PART_NAMES.map(name => {
      const meta = parts[name];
      requireEvidence(
        meta && SHA256.test(meta.digest) && Number.isSafeInteger(meta.rows)
          && Number.isSafeInteger(meta.dataBytes),
        'ARCHIVE_FORMAT', 'Published session part is missing its metadata', { part: name },
      );
      return { name, digest: meta.digest, rows: meta.rows, dataBytes: meta.dataBytes };
    });

    const mappingsReader = await new PartReader(join(dir, 'mappings')).open();
    let mappingRows;
    try {
      mappingRows = [];
      for (let i = 0; i < mappingsReader.length; i += 1) mappingRows.push(await mappingsReader.rowAt(i));
    } finally {
      await mappingsReader.close();
    }

    const partDigests = Object.fromEntries(partMetas.map(part => [part.name, part.digest]));
    const manifest = {
      format: ARCHIVE_FORMAT_V2,
      digest,
      reportBytes,
      workload: reportMeta.workload,
      evidence: reportMeta.evidence,
      counts: reportMeta.counts,
      coverage: reportMeta.coverage,
      lanes: reportMeta.lanes,
      metrics,
      mappingCount: mappingRows.length,
      artifacts: compactArtifacts(mappingRows),
      parts: partMetas,
    };
    manifest.seal = sealManifest(manifest, partDigests);
    const bytes = Buffer.from(JSON.stringify(manifest) + '\n', 'utf8');
    requireEvidence(bytes.length <= 256 * 1024, 'REPORT_SIZE', 'Session manifest exceeds its size limit');
    const staged = join(dir, '.manifest.tmp');
    const handle = await open(staged, 'wx', 0o600);
    try {
      await handle.writeFile(bytes);
      await handle.sync();
    } finally {
      await handle.close();
    }
    await rename(staged, join(dir, 'manifest.json'));
    await syncDirectory(dir);
    return new SessionArchive(dir, manifest);
  }

  // Verifies every part file digest and row count before detail rows are
  // served. The result is cached for the lifetime of this handle.
  async verifyParts() {
    if (this.#verified) return;
    const expected = Object.fromEntries(this.#manifest.parts.map(part => [part.name, part]));
    for (const name of PART_NAMES) {
      const reader = await this.#openPart(name);
      requireEvidence(
        reader.digest === expected[name].digest && reader.length === expected[name].rows,
        'ARCHIVE_DIGEST', 'Session part failed its integrity check', { part: name },
      );
    }
    this.#verified = true;
  }

  async #openPart(name) {
    let reader = this.#readers.get(name);
    if (!reader) {
      reader = await new PartReader(join(this.#dir, name)).open();
      this.#readers.set(name, reader);
    }
    return reader;
  }

  async part(name) {
    requireEvidence(PART_NAMES.includes(name), 'QUERY', 'Invalid archive view');
    await this.verifyParts();
    return this.#openPart(name);
  }

  // Re-validates a supplied receipt digest against this exact snapshot.
  expectDigest(expect) {
    requireEvidence(
      expect === undefined || (typeof expect === 'string' && SHA256.test(expect)),
      'AUDIT_ARGUMENTS', 'Expected snapshot digest must be lowercase SHA-256',
    );
    if (expect !== undefined) {
      requireEvidence(
        this.#manifest.digest === expect,
        'AUDIT_RECEIPT', 'Saved receipt does not refer to this archive snapshot',
        { expected: expect, found: this.#manifest.digest },
      );
    }
  }

  async close() {
    for (const reader of this.#readers.values()) await reader.close();
    this.#readers.clear();
  }
}

function stripSeal(manifest) {
  const copy = { ...manifest };
  delete copy.seal;
  return copy;
}

async function readBounded(path) {
  const handle = await open(path, 'r');
  try {
    const info = await handle.stat();
    requireEvidence(info.isFile() && info.size <= 256 * 1024, 'ARCHIVE_FORMAT', 'Session manifest has an invalid size');
    const bytes = Buffer.alloc(info.size);
    const result = await handle.read(bytes, 0, bytes.length, 0);
    requireEvidence(result.bytesRead === bytes.length, 'ARCHIVE_PART', 'Session manifest is truncated');
    return bytes;
  } finally {
    await handle.close();
  }
}

async function syncDirectory(dir) {
  if (process.platform === 'win32') return;
  const handle = await open(dir, 'r');
  try {
    await handle.sync();
  } finally {
    await handle.close();
  }
}
