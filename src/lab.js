import { constants } from 'node:fs';
import { open } from 'node:fs/promises';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { readCapture } from './capture/reader.js';
import { MAX_CAPTURE_BYTES } from './capture/wire.js';
import { COMPONENT, loadCatalog } from './elf/catalog.js';
import { requireEvidence } from './errors.js';
import { Replay } from './replay/calls.js';
import { compareReports, projectMetrics } from './report/metrics.js';
import { IngestBuilder } from './report/ingest.js';

// In-memory analysis used by the replay audit and unit tests: the whole
// capture is small enough here because callers already validated its bounds,
// and the audit compares a rebuilt report object against an archived envelope.
export async function analyze({ capture, catalog, workload }) {
  requireEvidence(typeof workload === 'string' && COMPONENT.test(workload), 'WORKLOAD', 'Invalid workload identifier');
  const artifacts = await loadCatalog(catalog);
  const replay = new Replay(artifacts);
  const flags = constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0);
  const handle = await open(capture, flags);
  let evidence;
  try {
    const info = await handle.stat();
    requireEvidence(info.isFile(), 'FILE_TYPE', 'Expected a regular local capture file');
    requireEvidence(info.size <= MAX_CAPTURE_BYTES, 'CAPTURE_SIZE', 'Capture exceeds its size limit');
    const chunks = handle.createReadStream({ autoClose: false });
    evidence = await readCapture(chunks, { onEvent: event => replay.accept(event) });
    requireEvidence(evidence.byteLength === info.size, 'FILE_CHANGED', 'Capture changed size during analysis');
  } finally {
    await handle.close();
  }
  return { workload, ...projectMetrics(replay.finish(evidence)) };
}

// Memory-bounded ingest: finished call and diagnostic rows are spilled to the
// local disk as the capture streams in, so heap use stays independent of the
// number of observed calls. Any failure removes the partial staging tree,
// leaving no visible session behind.
export async function ingest(archive, request) {
  const { capture, catalog, workload } = request;
  requireEvidence(typeof workload === 'string' && COMPONENT.test(workload), 'WORKLOAD', 'Invalid workload identifier');
  await archive.sweepStaging();
  const stagingDir = join(archive.root, '.pending-staging-' + randomUUID());
  const artifacts = await loadCatalog(catalog);
  const builder = new IngestBuilder(stagingDir, workload, artifacts);
  let finished;
  try {
    await builder.prepare();
    const evidence = await builder.readCaptureFile(capture);
    finished = await builder.finish(evidence);
  } catch (error) {
    await builder.abandon().catch(() => {});
    throw error;
  }
  const receipt = await archive.commitStreaming(builder, finished);
  return { ...receipt, counts: finished.reportMeta.counts, coverage: finished.reportMeta.coverage };
}

export async function compare(archive, baseline, candidate) {
  const [left, right] = await Promise.all([archive.read(baseline), archive.read(candidate)]);
  return {
    baselineDigest: left.digest,
    candidateDigest: right.digest,
    ...compareReports(reportView(left), reportView(right)),
  };
}

// Adapts either a v1 envelope or an open v2 session to the shape compareReports
// expects, without materializing detail rows (metrics live in the manifest).
function reportView(item) {
  if (item.format === 2) {
    const view = item.report;
    return {
      workload: view.workload,
      evidence: view.evidence,
      coverage: view.coverage,
      metrics: view.metrics,
    };
  }
  return item.report;
}
