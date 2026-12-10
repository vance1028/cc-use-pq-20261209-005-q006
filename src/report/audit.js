import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { SHA256 } from '../capture/wire.js';
import { requireEvidence } from '../errors.js';
import { analyze } from '../lab.js';
import { CanonicalHasher, hashReport } from './canonical.js';
import { PartReader } from './spill.js';
import { replayToParts } from './ingest.js';

function originalArtifacts(report) {
  const byDigest = new Map();
  for (const record of report.mappings) {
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
  return [...byDigest.values()].sort((a, b) =>
    a.digest < b.digest ? -1 : a.digest > b.digest ? 1 : 0);
}

function inspectArchive(item) {
  const { digest, report } = item;
  const { evidence, coverage, workload } = report;
  return {
    status: 'verified-snapshot',
    session: evidence.session,
    snapshotDigest: digest,
    captureSha256: evidence.captureSha256,
    workload,
    evidenceState: coverage.state,
    artifacts: originalArtifacts(report),
  };
}

function verifyReconstruction(archived, reconstructed) {
  const expected = archived.evidence;
  const found = reconstructed.evidence;
  requireEvidence(
    found.session === expected.session,
    'AUDIT_SESSION', 'Original capture belongs to a different session',
    { expected: expected.session, found: found.session },
  );
  requireEvidence(
    found.captureSha256 === expected.captureSha256,
    'AUDIT_CAPTURE', 'Original capture differs from archived evidence',
    { expected: expected.captureSha256, found: found.captureSha256 },
  );
  const archivedArtifacts = originalArtifacts(archived);
  const checkedArtifacts = originalArtifacts(reconstructed);
  for (const [i, expectedArtifact] of archivedArtifacts.entries()) {
    const actual = checkedArtifacts[i];
    requireEvidence(
      actual?.digest === expectedArtifact.digest && actual.component === expectedArtifact.component
        && actual.size === expectedArtifact.size && actual.instances === expectedArtifact.instances,
      'AUDIT_CATALOG', 'Artifact identity or component association differs from the archived report',
      { artifact: expectedArtifact.digest, component: expectedArtifact.component },
    );
  }
  requireEvidence(
    JSON.stringify(reconstructed) === JSON.stringify(archived),
    'AUDIT_REPLAY', 'Recomputed analysis differs from the sealed snapshot',
  );
}

// v2 audit summary uses the compact artifact list stored in the manifest.
function inspectSession(session) {
  const view = session.report;
  return {
    status: 'verified-snapshot',
    session: view.evidence.session,
    snapshotDigest: session.digest,
    captureSha256: view.evidence.captureSha256,
    workload: view.workload,
    evidenceState: view.coverage.state,
    artifacts: view.artifacts,
  };
}

// Streams the archived parts back through the canonical hasher to recompute
// the receipt digest, one row at a time, without loading the snapshot.
async function recomputeSessionDigest(session, dir) {
  const readers = {};
  try {
    for (const name of ['mappings', 'calls', 'diagnostics']) {
      readers[name] = await new PartReader(join(dir, name)).open();
    }
    const view = session.report;
    const hasher = new CanonicalHasher();
    await hashReport(hasher, {
      workload: view.workload,
      evidence: view.evidence,
      mappings: readers.mappings,
      calls: readers.calls,
      diagnostics: readers.diagnostics,
      lanes: view.lanes,
      counts: view.counts,
      coverage: view.coverage,
      metrics: view.metrics,
    });
    return { digest: hasher.digest(), reportBytes: hasher.bytes };
  } finally {
    for (const reader of Object.values(readers)) await reader.close();
  }
}

// Compares two part readers row by row in indexed (sequence) order. Only one
// row per side is held at a time, so detail auditing stays memory-bounded.
async function assertPartsMatch(archivedDir, rebuiltDir, label) {
  const archived = await new PartReader(join(archivedDir, label)).open();
  const rebuilt = await new PartReader(join(rebuiltDir, label)).open();
  try {
    requireEvidence(archived.length === rebuilt.length,
      'AUDIT_REPLAY', 'Recomputed analysis differs from the sealed snapshot', { part: label });
    for (let i = 0; i < archived.length; i += 1) {
      const [left, right] = await Promise.all([archived.rowAt(i), rebuilt.rowAt(i)]);
      requireEvidence(
        JSON.stringify(left) === JSON.stringify(right),
        'AUDIT_REPLAY', 'Recomputed analysis differs from the sealed snapshot', { part: label, index: i },
      );
    }
  } finally {
    await archived.close();
    await rebuilt.close();
  }
}

// Streaming equivalent of originalArtifacts(): aggregates component identity
// from mapping rows without holding the whole mapping part in memory.
async function artifactsFromReader(mappingReader) {
  const byDigest = new Map();
  for await (const record of mappingReader) {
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
  return [...byDigest.values()].sort((a, b) =>
    a.digest < b.digest ? -1 : a.digest > b.digest ? 1 : 0);
}

async function verifySessionReplay(session, dir, capture, catalog) {
  await session.verifyParts();
  const view = session.report;
  const stagingParent = await mkdtemp(join(tmpdir(), 'lensline-audit-'));
  const stagingDir = join(stagingParent, 'replay');
  const replayed = await replayToParts(stagingDir, {
    capture, catalog, workload: view.workload,
  });
  try {
    const meta = replayed.reportMeta;
    requireEvidence(
      meta.evidence.session === view.evidence.session,
      'AUDIT_SESSION', 'Original capture belongs to a different session',
      { expected: view.evidence.session, found: meta.evidence.session },
    );
    requireEvidence(
      meta.evidence.captureSha256 === view.evidence.captureSha256,
      'AUDIT_CAPTURE', 'Original capture differs from archived evidence',
      { expected: view.evidence.captureSha256, found: meta.evidence.captureSha256 },
    );

    const mappingReader = await new PartReader(join(stagingDir, 'mappings')).open();
    let rebuiltArtifacts;
    try {
      rebuiltArtifacts = await artifactsFromReader(mappingReader);
    } finally {
      await mappingReader.close();
    }
    for (const [i, expectedArtifact] of view.artifacts.entries()) {
      const actual = rebuiltArtifacts[i];
      requireEvidence(
        actual?.digest === expectedArtifact.digest && actual.component === expectedArtifact.component
          && actual.size === expectedArtifact.size && actual.instances === expectedArtifact.instances,
        'AUDIT_CATALOG', 'Artifact identity or component association differs from the archived report',
        { artifact: expectedArtifact.digest, component: expectedArtifact.component },
      );
    }

    // Scalar sections must match the compact manifest summary.
    requireEvidence(
      JSON.stringify(meta.counts) === JSON.stringify(view.counts)
        && JSON.stringify(meta.coverage) === JSON.stringify(view.coverage)
        && JSON.stringify(meta.lanes) === JSON.stringify(view.lanes)
        && JSON.stringify(replayed.metrics) === JSON.stringify(view.metrics),
      'AUDIT_REPLAY', 'Recomputed analysis differs from the sealed snapshot',
    );

    // Every detail row in each part must equal the sealed snapshot.
    for (const name of ['mappings', 'calls', 'diagnostics']) {
      await assertPartsMatch(dir, stagingDir, name);
    }

    // The canonical receipt recomputed from sealed parts must match.
    const recomputed = await recomputeSessionDigest(session, dir);
    requireEvidence(
      recomputed.digest === session.digest && recomputed.reportBytes === view.reportBytes,
      'AUDIT_REPLAY', 'Recomputed analysis differs from the sealed snapshot',
    );
  } finally {
    await replayed.builder.abandon().catch(() => {});
    await rm(stagingParent, { recursive: true, force: true });
  }
}

export async function audit(archive, sessionId, { capture, catalog, expect } = {}) {
  requireEvidence(
    Boolean(capture) === Boolean(catalog),
    'AUDIT_ARGUMENTS', 'Original capture and catalog must be supplied together',
  );
  const item = await archive.read(sessionId);
  try {
    if (item.format === 2) {
      const session = item;
      session.expectDigest(expect);
      const summary = inspectSession(session);
      if (capture) {
        const dir = join(archive.root, sessionId);
        await verifySessionReplay(session, dir, capture, catalog);
        summary.status = 'verified-replay';
      } else {
        await session.verifyParts();
      }
      return summary;
    }

    requireEvidence(
      expect === undefined || (typeof expect === 'string' && SHA256.test(expect)),
      'AUDIT_ARGUMENTS', 'Expected snapshot digest must be lowercase SHA-256',
    );
    if (expect !== undefined) {
      requireEvidence(
        item.digest === expect,
        'AUDIT_RECEIPT', 'Saved receipt does not refer to this archive snapshot',
        { expected: expect, found: item.digest },
      );
    }
    const summary = inspectArchive(item);
    if (capture) {
      const rebuilt = await analyze({ capture, catalog, workload: item.report.workload });
      verifyReconstruction(item.report, rebuilt);
      summary.status = 'verified-replay';
    }
    return summary;
  } finally {
    if (item.format === 2) await item.close();
  }
}
