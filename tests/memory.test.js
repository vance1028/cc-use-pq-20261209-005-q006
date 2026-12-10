import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { mkdtemp, readdir, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { encodeCapture } from '../src/capture/reader.js';
import { compileWorkload } from './fixtures/native-workload.js';

// A capture close to the 250k-event format limit with many short calls,
// periodic load-generation turnover, and single-lane collection loss.
async function buildNearLimitCapture(root, workload) {
  const artifact = workload.variants[0].digest;
  await writeFile(join(root, 'catalog.json'), JSON.stringify({
    version: 1,
    artifacts: [{ file: workload.variants[0].name, component: 'mean-probe', sha256: artifact }],
  }));
  const session = 'c'.repeat(32);
  const bias = 0x400000000000n;
  const events = [{ kind: 'map', time: 0n, instance: 1, artifact, bias }];
  let time = 0n;
  let callId = 1;
  let instance = 1;
  let n = 0;
  const target = 240000;
  while (events.length < target - 20) {
    const lane = 1 + (n % 8);
    const call = callId++;
    events.push({ kind: 'enter', time, lane, call, pc: bias + 0x1100n });
    time += 10n;
    events.push({ kind: 'exit', time, lane, call });
    time += 2n;
    n += 1;
    if (n % 20000 === 0 && events.length < target - 10) {
      events.push({ kind: 'unmap', time, instance });
      instance += 1;
      events.push({ kind: 'map', time, instance, artifact, bias });
    }
    if (n % 30000 === 0) events.push({ kind: 'loss', time, lane: 3, dropped: 5 });
  }
  events.push({ kind: 'unmap', time, instance });
  const bytes = encodeCapture(session, events);
  const capture = join(root, 'stress.ctrc');
  await writeFile(capture, bytes);
  return { capture, catalog: join(root, 'catalog.json'), session, eventCount: events.length, bytes };
}

function runCli(args, { heapMiB = 128, env = {} } = {}) {
  return spawnSync(process.execPath,
    [`--max-old-space-size=${heapMiB}`, 'src/main.js', ...args],
    { encoding: 'utf8', env: { ...process.env, ...env } });
}

// Spawns a bounded CLI child and samples its real peak resident set from
// /proc/<pid>/status, returning the parsed stdout alongside the measured peak.
function runCliWithPeakRss(args, { heapMiB = 128 } = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath,
      [`--max-old-space-size=${heapMiB}`, 'src/main.js', ...args],
      { env: { ...process.env } });
    let stdout = '';
    let stderr = '';
    let peakKib = 0;
    child.stdout.on('data', chunk => { stdout += chunk; });
    child.stderr.on('data', chunk => { stderr += chunk; });
    const sampler = setInterval(() => {
      readFile(`/proc/${child.pid}/status`, 'utf8')
        .then(text => {
          const match = text.match(/VmHWM:\s*(\d+)/u);
          if (match) peakKib = Math.max(peakKib, Number(match[1]));
        })
        .catch(() => {});
    }, 5);
    child.on('error', reject);
    child.on('close', code => {
      clearInterval(sampler);
      resolve({ code, stdout: stdout.trim(), stderr: stderr.trim(), peakRssMiB: peakKib / 1024 });
    });
  });
}

test('a near-limit capture is ingested and read within a 192 MiB-class memory budget', { timeout: 120000 }, async t => {
  const root = await mkdtemp(join(tmpdir(), 'lensline-membudget-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const workload = await compileWorkload(root);
  const built = await buildNearLimitCapture(root, workload);
  assert.ok(built.eventCount > 230000);
  const store = join(root, 'store');

  const ingestRun = await runCliWithPeakRss(['ingest', '--store', store,
    '--capture', built.capture, '--catalog', built.catalog, '--workload', 'stress-wl'], { heapMiB: 128 });
  assert.equal(ingestRun.code, 0, ingestRun.stderr);
  const receipt = JSON.parse(ingestRun.stdout);
  assert.equal(receipt.coverage.state, 'qualified');
  assert.ok(receipt.counts.calls > 100000);
  assert.ok(receipt.counts.complete > 0);
  // The bounded ingest process itself must stay under the 192 MiB budget.
  assert.ok(ingestRun.peakRssMiB > 0, 'peak RSS sampler must observe the child process');
  assert.ok(ingestRun.peakRssMiB < 192,
    `ingest peak RSS ${ingestRun.peakRssMiB.toFixed(1)} MiB exceeded the 192 MiB budget`);

  // The committed session is a disk-backed directory (report far exceeds the
  // inline threshold), proving rows were spilled rather than retained.
  const sessionDir = join(store, built.session);
  const files = await readdir(sessionDir);
  for (const required of ['manifest.json', 'calls.rows', 'calls.index', 'diagnostics.rows', 'mappings.rows']) {
    assert.ok(files.includes(required), `missing ${required}`);
  }

  // Random late-page access under the same heap cap must succeed, stay bound to
  // the identical receipt, and remain within budget.
  const readRun = await runCliWithPeakRss(['read', '--store', store, '--session', built.session,
    '--view', 'calls', '--after', '200000', '--limit', '500'], { heapMiB: 128 });
  assert.equal(readRun.code, 0, readRun.stderr);
  assert.ok(readRun.peakRssMiB < 192, `read peak RSS ${readRun.peakRssMiB.toFixed(1)} MiB exceeded budget`);
  const page = JSON.parse(readRun.stdout);
  assert.equal(page.digest, receipt.digest);
  assert.ok(page.items.length > 0);
  assert.ok(page.items.every(row => row.entrySeq > 200000));

  // Parts-only verification also fits the budget and confirms the receipt.
  const verifyRun = await runCliWithPeakRss(['verify', '--store', store, '--session', built.session,
    '--expect', receipt.digest], { heapMiB: 128 });
  assert.equal(verifyRun.code, 0, verifyRun.stderr);
  assert.ok(verifyRun.peakRssMiB < 192, `verify peak RSS ${verifyRun.peakRssMiB.toFixed(1)} MiB exceeded budget`);
  assert.equal(JSON.parse(verifyRun.stdout).snapshotDigest, receipt.digest);
});

test('streaming ingest under a tight heap never corrupts the receipt', { timeout: 120000 }, async t => {
  const root = await mkdtemp(join(tmpdir(), 'lensline-tightheap-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const workload = await compileWorkload(root);
  const built = await buildNearLimitCapture(root, workload);
  // A second, unconstrained run provides the reference receipt.
  const refStore = join(root, 'ref');
  const boundedStore = join(root, 'bounded');
  const ref = runCli(['ingest', '--store', refStore, '--capture', built.capture,
    '--catalog', built.catalog, '--workload', 'stress-wl'], { heapMiB: 512 });
  assert.equal(ref.status, 0, ref.stderr);
  const tight = runCli(['ingest', '--store', boundedStore, '--capture', built.capture,
    '--catalog', built.catalog, '--workload', 'stress-wl'], { heapMiB: 96 });
  assert.equal(tight.status, 0, tight.stderr);
  assert.equal(JSON.parse(tight.stdout).digest, JSON.parse(ref.stdout).digest);
});
