import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { SpillPart, PartReader } from '../src/report/spill.js';
import { CanonicalHasher, hashReport } from '../src/report/canonical.js';

async function workspace() {
  const root = await mkdtemp(join(tmpdir(), 'lensline-spill-'));
  return { root, cleanup: () => rm(root, { recursive: true, force: true }) };
}

test('spill part sorts rows by sequence with stable insertion order', async t => {
  const { root, cleanup } = await workspace();
  t.after(cleanup);
  const part = new SpillPart(root, 'calls');
  await part.open();
  const rows = [
    { entrySeq: 5, lane: 1, mark: 'e' },
    { entrySeq: 1, lane: 2, mark: 'a' },
    { entrySeq: 5, lane: 3, mark: 'e2' },
    { entrySeq: 3, lane: 1, mark: 'c' },
  ];
  for (const row of rows) await part.append(row.entrySeq, row);
  const meta = await part.finalize();
  assert.equal(meta.rows, 4);

  const ordered = [];
  for await (const row of part.rows()) ordered.push(row.mark);
  assert.deepEqual(ordered, ['a', 'c', 'e', 'e2']);
  await part.remove();
});

test('part reader round-trips rows and exposes a stable digest', async t => {
  const { root, cleanup } = await workspace();
  t.after(cleanup);
  const part = new SpillPart(root, 'diagnostics');
  await part.open();
  for (let i = 0; i < 20; i += 1) {
    await part.append(i + 1, { seq: i + 1, lane: 1, code: 'reported-loss', dropped: i });
  }
  const meta = await part.finalize();

  const reader = await new PartReader(join(root, 'diagnostics')).open();
  try {
    assert.equal(reader.length, 20);
    assert.equal(reader.digest, meta.digest);
    assert.equal(reader.seqAt(0), 1);
    assert.equal(reader.seqAt(19), 20);
    const mid = await reader.rowAt(10);
    assert.equal(mid.dropped, 10);
    const streamed = [];
    for await (const row of reader) streamed.push(row.dropped);
    assert.deepEqual(streamed, Array.from({ length: 20 }, (_, i) => i));
  } finally {
    await reader.close();
  }
});

test('an empty part is readable and hashes as the empty SHA-256 input', async t => {
  const { root, cleanup } = await workspace();
  t.after(cleanup);
  const part = new SpillPart(root, 'mappings');
  await part.open();
  const meta = await part.finalize();
  assert.equal(meta.rows, 0);
  const reader = await new PartReader(join(root, 'mappings')).open();
  try {
    assert.equal(reader.length, 0);
    assert.equal(reader.digest, 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855');
  } finally {
    await reader.close();
  }
});

test('canonical streaming hash matches JSON.stringify of the same report', async () => {
  const report = {
    workload: 'three-readings-v1',
    evidence: {
      session: 'ab'.repeat(16), clock: 'monotonic-ns', events: 9,
      lastNs: '123', byteLength: 400, captureSha256: 'cd'.repeat(32),
    },
    mappings: [{ instance: 1, loadSeq: 1, ranges: [{ start: '0x10', end: '0x20' }] }],
    calls: [
      { entrySeq: 2, lane: 1, inclusiveNs: '10', exclusiveNs: '4', resolution: { status: 'resolved' } },
    ],
    diagnostics: [],
    lanes: [{ lane: 1, lossEpochs: 0, dropped: 0 }],
    counts: { calls: 1, complete: 1, incomplete: 0, unresolved: 0, unresolvedComplete: 0 },
    coverage: { state: 'complete', notices: [] },
    metrics: [],
  };
  const expectedDigest = createHash('sha256')
    .update(JSON.stringify(report) + '\n').digest('hex');

  const hasher = new CanonicalHasher();
  await hashReport(hasher, {
    workload: report.workload,
    evidence: report.evidence,
    mappings: report.mappings,
    calls: report.calls,
    diagnostics: report.diagnostics,
    lanes: report.lanes,
    counts: report.counts,
    coverage: report.coverage,
    metrics: report.metrics,
  });
  assert.equal(hasher.bytes, Buffer.byteLength(JSON.stringify(report) + '\n'));
  assert.equal(hasher.digest(), expectedDigest);
});

test('canonical hasher rejects writes after being finalized', () => {
  const hasher = new CanonicalHasher();
  hasher.raw('abc');
  hasher.digest();
  assert.throws(() => hasher.raw('d'), { code: 'REPORT_SIZE' });
});

test('backpressure keeps every row intact across many small and oversized appends', async t => {
  const { root, cleanup } = await workspace();
  t.after(cleanup);
  const part = new SpillPart(root, 'calls');
  await part.open();
  const total = 5000;
  // Awaiting each append exercises the drain-gate path without retaining rows.
  for (let i = 0; i < total; i += 1) {
    await part.append(i + 1, { entrySeq: i + 1, lane: (i % 4) + 1, payload: 'x'.repeat(40) });
  }
  // A single record larger than the in-flight threshold must not deadlock.
  await part.append(total + 1, { entrySeq: total + 1, lane: 1, payload: 'z'.repeat(2_000_000) });
  const meta = await part.finalize();
  assert.equal(meta.rows, total + 1);

  let count = 0;
  let previous = 0;
  for await (const row of part.rows()) {
    assert.equal(row.entrySeq, previous + 1);
    previous = row.entrySeq;
    count += 1;
  }
  assert.equal(count, total + 1);
  await part.remove();
});
