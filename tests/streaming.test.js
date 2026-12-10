import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import {
  mkdir, mkdtemp, readdir, rm, writeFile,
} from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { encodeCapture } from '../src/capture/reader.js';
import { analyze, ingest } from '../src/lab.js';
import { Archive } from '../src/report/archive.js';
import { envelope } from '../src/report/envelope.js';
import { pageOf, summaryOf } from '../src/report/query.js';
import { compileWorkload, recordWorkload, insertLoss } from './fixtures/native-workload.js';

function cliFactory(store, extraEnv = {}) {
  return (command, ...args) => JSON.parse(execFileSync(
    process.execPath, ['src/main.js', command, '--store', store, ...args],
    { encoding: 'utf8', env: { ...process.env, ...extraEnv } },
  ));
}

test('streaming ingest receipt is identical to the in-memory envelope and keeps v1 layout', async t => {
  const root = await mkdtemp(join(tmpdir(), 'lensline-stream-v1-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const workload = await compileWorkload(root);
  const rec = await recordWorkload(root, workload, 0, 'a'.repeat(32));
  const reference = envelope(await analyze({
    capture: rec.capture, catalog: rec.catalog, workload: rec.workload,
  }));

  const archive = new Archive(join(root, 'store'));
  const receipt = await ingest(archive, {
    capture: rec.capture, catalog: rec.catalog, workload: rec.workload,
  });
  assert.equal(receipt.digest, reference.digest);
  assert.deepEqual(await readdir(join(root, 'store')), ['a'.repeat(32) + '.json']);

  const retry = await ingest(archive, {
    capture: rec.capture, catalog: rec.catalog, workload: rec.workload,
  });
  assert.equal(retry.reused, true);
  assert.equal(retry.digest, reference.digest);
});

test('default small-session v1 snapshot preserves loss evidence and summary semantics', async t => {
  const root = await mkdtemp(join(tmpdir(), 'lensline-loss-v1-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const workload = await compileWorkload(root);
  const gap = await recordWorkload(root, workload, 1, 'b'.repeat(32), insertLoss);
  const report = await analyze({ capture: gap.capture, catalog: gap.catalog, workload: gap.workload });
  const env = envelope(report);

  const archive = new Archive(join(root, 'store'));
  const receipt = await ingest(archive, {
    capture: gap.capture, catalog: gap.catalog, workload: gap.workload,
  });
  assert.equal(receipt.digest, env.digest);
  assert.ok(receipt.counts.incomplete > 0 && receipt.counts.complete > 0);
  assert.equal(receipt.counts.calls, receipt.counts.complete + receipt.counts.incomplete);

  const item = await archive.read('b'.repeat(32));
  const page = pageOf(item, 'calls', { limit: 500 });
  assert.ok(page.items.some(c => c.status === 'capture-loss' && c.inclusiveNs === null));
  assert.ok(page.items.some(c => c.status === 'complete' && c.epoch === 1));
  assert.equal(summaryOf(item).coverage.state, 'qualified');
});

test('an interrupted ingest leaves no visible session and a retry succeeds', async t => {
  const root = await mkdtemp(join(tmpdir(), 'lensline-interrupt-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const workload = await compileWorkload(root);
  const rec = await recordWorkload(root, workload, 0, 'a'.repeat(32));
  const store = join(root, 'store');
  await mkdir(store, { recursive: true });
  const staging = join(store, '.pending-staging-deadbeef');
  await mkdir(staging, { recursive: true });
  await writeFile(join(staging, 'calls.rows'), 'partial');
  await writeFile(join(staging, 'calls.index'), '');
  await writeFile(join(store, '.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-orphan.tmp'), 'x');

  const archive = new Archive(store);
  assert.deepEqual(await archive.list(), []);
  const receipt = await ingest(archive, {
    capture: rec.capture, catalog: rec.catalog, workload: rec.workload,
  });
  const names = await readdir(store);
  assert.ok(!names.some(n => n.includes('staging') || n.endsWith('.tmp')));
  assert.deepEqual(await archive.list(), ['a'.repeat(32)]);

  const retry = await ingest(archive, {
    capture: rec.capture, catalog: rec.catalog, workload: rec.workload,
  });
  assert.equal(retry.reused, true);
  assert.equal(retry.digest, receipt.digest);
});

test('v1 replay audit accepts the original capture and rejects a different one', async t => {
  const root = await mkdtemp(join(tmpdir(), 'lensline-audit-v1-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const workload = await compileWorkload(root);
  const first = await recordWorkload(root, workload, 0, 'a'.repeat(32));
  const other = await recordWorkload(root, workload, 1, 'b'.repeat(32));
  const store = join(root, 'store');
  const archive = new Archive(store);
  const receipt = await ingest(archive, {
    capture: first.capture, catalog: first.catalog, workload: first.workload,
  });
  const cli = cliFactory(store);
  const verified = cli('verify', '--session', 'a'.repeat(32), '--expect', receipt.digest,
    '--capture', first.capture, '--catalog', first.catalog);
  assert.equal(verified.status, 'verified-replay');
  assert.throws(
    () => cli('verify', '--session', 'a'.repeat(32),
      '--capture', other.capture, '--catalog', other.catalog),
    error => JSON.parse(error.stderr).code === 'AUDIT_SESSION',
  );
});

test('paging across fresh processes always returns the same receipt', async t => {
  const root = await mkdtemp(join(tmpdir(), 'lensline-restart-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const workload = await compileWorkload(root);
  const artifact = workload.variants[0].digest;
  await writeFile(join(root, 'catalog.json'), JSON.stringify({
    version: 1,
    artifacts: [{ file: workload.variants[0].name, component: 'mean-probe', sha256: artifact }],
  }));
  const session = 'd'.repeat(32);
  const bias = 0x500000000000n;
  const events = [{ kind: 'map', time: 0n, instance: 1, artifact, bias }];
  let time = 0n;
  for (let i = 1; i <= 300; i += 1) {
    events.push({ kind: 'enter', time, lane: 1, call: i, pc: bias + 0x1100n });
    time += 5n;
    events.push({ kind: 'exit', time, lane: 1, call: i });
    time += 1n;
  }
  events.push({ kind: 'unmap', time, instance: 1 });
  await writeFile(join(root, 'big.ctrc'), encodeCapture(session, events));

  const store = join(root, 'store');
  const cli = cliFactory(store, { LENSLINE_INLINE_LIMIT: '0' });
  const receipt = cli('ingest', '--capture', join(root, 'big.ctrc'),
    '--catalog', join(root, 'catalog.json'), '--workload', 'wl');

  let after;
  let rows = 0;
  do {
    const args = ['read', '--session', session, '--view', 'calls', '--limit', '7'];
    if (after !== undefined) args.push('--after', String(after));
    const page = cli(...args);
    assert.equal(page.digest, receipt.digest);
    after = page.nextAfter;
    rows += page.items.length;
  } while (after !== null);
  assert.equal(rows, 300);

  const late = cli('read', '--session', session, '--view', 'calls', '--after', '500', '--limit', '7');
  assert.equal(late.digest, receipt.digest);
  assert.ok(late.items.every(r => r.entrySeq > 500));

  const shown = cli('show', '--session', session);
  assert.equal(shown.digest, receipt.digest);
  const verified = cli('verify', '--session', session, '--expect', receipt.digest);
  assert.equal(verified.snapshotDigest, receipt.digest);
});
