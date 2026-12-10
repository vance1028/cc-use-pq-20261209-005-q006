// Force every snapshot in this file onto the disk-backed v2 layout. This must
// be set before any report module is imported because the threshold is read
// once at module load.
process.env.LENSLINE_INLINE_LIMIT = '0';

const assert = (await import('node:assert/strict')).default;
const { test } = await import('node:test');
const { mkdtemp, readdir, rm, readFile, writeFile } = await import('node:fs/promises');
const { tmpdir } = await import('node:os');
const { join } = await import('node:path');
const { analyze, ingest } = await import('../src/lab.js');
const { Archive } = await import('../src/report/archive.js');
const { envelope } = await import('../src/report/envelope.js');
const {
  pageOf, summaryOf, pageOfSession, summaryOfSession,
} = await import('../src/report/query.js');
const { compileWorkload, recordWorkload, insertLoss } = await import('./fixtures/native-workload.js');

test('v2 disk snapshot is observationally identical to the unbounded v1 report', async t => {
  const root = await mkdtemp(join(tmpdir(), 'lensline-v2-parity-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const workload = await compileWorkload(root);
  const clean = await recordWorkload(root, workload, 0, 'a'.repeat(32));
  const gap = await recordWorkload(root, workload, 1, 'b'.repeat(32), insertLoss);

  const cleanReport = await analyze({ capture: clean.capture, catalog: clean.catalog, workload: clean.workload });
  const gapReport = await analyze({ capture: gap.capture, catalog: gap.catalog, workload: gap.workload });
  const cleanEnv = envelope(cleanReport);
  const gapEnv = envelope(gapReport);

  const store = join(root, 'store');
  const archive = new Archive(store);
  const cleanReceipt = await ingest(archive, {
    capture: clean.capture, catalog: clean.catalog, workload: clean.workload,
  });
  const gapReceipt = await ingest(archive, {
    capture: gap.capture, catalog: gap.catalog, workload: gap.workload,
  });
  assert.equal(cleanReceipt.digest, cleanEnv.digest);
  assert.equal(gapReceipt.digest, gapEnv.digest);

  const layout = await readdir(store);
  assert.ok(layout.includes('a'.repeat(32)) && layout.includes('b'.repeat(32)));
  assert.ok((await readdir(join(store, 'a'.repeat(32)))).includes('manifest.json'));

  // Single-lane loss keeps evidence status on affected calls while complete
  // calls on other lanes (and later epochs) still count.
  assert.ok(gapReceipt.counts.incomplete > 0 && gapReceipt.counts.complete > 0);
  assert.equal(gapReceipt.counts.calls, gapReceipt.counts.complete + gapReceipt.counts.incomplete);

  const gapHandle = await archive.read('b'.repeat(32));
  assert.equal(gapHandle.format, 2);
  const gapSummary = summaryOfSession(gapHandle);
  assert.deepEqual(gapSummary.counts, summaryOf({ digest: gapEnv.digest, report: gapReport }).counts);
  assert.deepEqual(gapSummary.metrics, gapReport.metrics);
  assert.equal(gapSummary.coverage.state, 'qualified');

  const cleanHandle = await archive.read('a'.repeat(32));
  const cleanItem = { digest: cleanEnv.digest, report: cleanReport };
  for (const view of ['calls', 'mappings', 'diagnostics']) {
    for (const opts of [{}, { limit: 1 }, { limit: 2 }, { lane: 1, limit: 3 }, { after: 4, limit: 500 }]) {
      if (view === 'mappings' && opts.lane !== undefined) continue;
      const v1 = pageOf(cleanItem, view, opts);
      const v2 = await pageOfSession(cleanHandle, view, opts);
      assert.deepEqual(v2.items, v1.items);
      assert.equal(v2.nextAfter, v1.nextAfter);
      assert.equal(v2.digest, cleanEnv.digest);
    }
  }

  const diagV1 = pageOf({ digest: gapEnv.digest, report: gapReport }, 'diagnostics', { limit: 1 });
  const diagV2 = await pageOfSession(gapHandle, 'diagnostics', { limit: 1 });
  assert.deepEqual(diagV2.items, diagV1.items);
  assert.equal(diagV2.nextAfter, diagV1.nextAfter);

  const lossPage = await pageOfSession(gapHandle, 'calls', { limit: 500 });
  assert.ok(lossPage.items.some(c => c.status === 'capture-loss' && c.inclusiveNs === null));
  assert.ok(lossPage.items.some(c => c.status === 'complete' && c.epoch === 1));

  await cleanHandle.close();
  await gapHandle.close();
});

test('v2 part and manifest tampering are both detected', async t => {
  const root = await mkdtemp(join(tmpdir(), 'lensline-v2-tamper-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const workload = await compileWorkload(root);
  const rec = await recordWorkload(root, workload, 0, 'a'.repeat(32));
  const archive = new Archive(join(root, 'store'));
  const receipt = await ingest(archive, {
    capture: rec.capture, catalog: rec.catalog, workload: rec.workload,
  });
  const sessionDir = join(root, 'store', 'a'.repeat(32));

  // Tamper a data part.
  const rowsPath = join(sessionDir, 'calls.rows');
  const original = await readFile(rowsPath);
  const tampered = Buffer.from(original);
  tampered[100] ^= 0x01;
  await writeFile(rowsPath, tampered);
  const badPart = await archive.read('a'.repeat(32));
  await assert.rejects(badPart.verifyParts(), { code: 'ARCHIVE_DIGEST' });
  await badPart.close();
  await writeFile(rowsPath, original);

  // Tamper the manifest.
  const manifestPath = join(sessionDir, 'manifest.json');
  const manifestOriginal = await readFile(manifestPath);
  const manifest = JSON.parse(manifestOriginal.toString('utf8'));
  manifest.counts.calls += 1;
  await writeFile(manifestPath, JSON.stringify(manifest) + '\n');
  await assert.rejects(archive.read('a'.repeat(32)), { code: 'ARCHIVE_DIGEST' });
  await writeFile(manifestPath, manifestOriginal);

  const restored = await archive.read('a'.repeat(32));
  await restored.verifyParts();
  assert.equal(restored.digest, receipt.digest);
  await restored.close();
});

test('v2 streaming replay audit matches the sealed snapshot and rejects drift', async t => {
  const root = await mkdtemp(join(tmpdir(), 'lensline-v2-audit-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const workload = await compileWorkload(root);
  const first = await recordWorkload(root, workload, 0, 'a'.repeat(32));
  const other = await recordWorkload(root, workload, 1, 'b'.repeat(32));
  const archive = new Archive(join(root, 'store'));
  const receipt = await ingest(archive, {
    capture: first.capture, catalog: first.catalog, workload: first.workload,
  });

  const ok = await archive.read('a'.repeat(32));
  await ok.close();
  const { audit } = await import('../src/report/audit.js');
  const summary = await audit(archive, 'a'.repeat(32), {
    expect: receipt.digest, capture: first.capture, catalog: first.catalog,
  });
  assert.equal(summary.status, 'verified-replay');

  await assert.rejects(
    audit(archive, 'a'.repeat(32), { capture: other.capture, catalog: other.catalog }),
    { code: 'AUDIT_SESSION' },
  );
});
