import { mkdir, open as openFile, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { constants } from 'node:fs';
import { readCapture } from '../capture/reader.js';
import { MAX_CAPTURE_BYTES } from '../capture/wire.js';
import { COMPONENT, loadCatalog } from '../elf/catalog.js';
import { requireEvidence } from '../errors.js';
import { Replay } from '../replay/calls.js';
import { MetricAccumulator } from './metrics.js';
import { CanonicalHasher, hashReport } from './canonical.js';
import { SpillPart } from './spill.js';
import { MAX_REPORT_BYTES } from './envelope.js';

export class IngestBuilder {
  #stagingDir;
  #calls;
  #diagnostics;
  #mappings;
  #metrics = new MetricAccumulator();
  #replay;
  #workload;
  #session = null;

  constructor(stagingDir, workload, artifacts) {
    requireEvidence(typeof workload === 'string' && COMPONENT.test(workload), 'WORKLOAD', 'Invalid workload identifier');
    this.#workload = workload;
    this.#stagingDir = stagingDir;
    const sink = {
      call: call => {
        this.#metrics.observeCall(call);
        return this.#calls.append(call.entrySeq, call);
      },
      diagnostic: diagnostic => {
        this.#metrics.notice(diagnostic.code);
        return this.#diagnostics.append(diagnostic.seq, diagnostic);
      },
    };
    this.#replay = new Replay(artifacts, sink);
  }

  get replay() {
    return this.#replay;
  }

  get session() {
    return this.#session;
  }

  get stagingPath() {
    return this.#stagingDir;
  }

  get spilloverParts() {
    return { calls: this.#calls, diagnostics: this.#diagnostics, mappings: this.#mappings };
  }

  async prepare() {
    await mkdir(this.#stagingDir, { recursive: true });
    this.#calls = new SpillPart(this.#stagingDir, 'calls');
    this.#diagnostics = new SpillPart(this.#stagingDir, 'diagnostics');
    this.#mappings = new SpillPart(this.#stagingDir, 'mappings');
    await Promise.all([this.#calls.open(), this.#diagnostics.open(), this.#mappings.open()]);
  }

  // Feed a local capture file through the streaming reader.
  async readCaptureFile(capture) {
    const flags = constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0);
    const handle = await openFile(capture, flags);
    let evidence;
    try {
      const info = await handle.stat();
      requireEvidence(info.isFile(), 'FILE_TYPE', 'Expected a regular local capture file');
      requireEvidence(info.size <= MAX_CAPTURE_BYTES, 'CAPTURE_SIZE', 'Capture exceeds its size limit');
      const chunks = handle.createReadStream({ autoClose: false, highWaterMark: 256 * 1024 });
      evidence = await readCapture(chunks, {
        onHeader: header => {
          this.#session = header.session;
        },
        // accept() is synchronous; flush() awaits any spill writes this event
        // produced, applying disk backpressure before the next frame is parsed.
        onEvent: async event => {
          this.#replay.accept(event);
          await this.#replay.flush();
        },
      });
      requireEvidence(evidence.byteLength === info.size, 'FILE_CHANGED', 'Capture changed size during analysis');
    } finally {
      await handle.close();
    }
    return evidence;
  }

  // Finalize replay state, spill mapping records, and produce both the v1
  // canonical digest and the compact manifest summary. Parts are finalized
  // (sorted indexes written) but remain in the staging directory until commit.
  async finish(evidence) {
    const replayed = this.#replay.finish(evidence);
    for (const [index, mapping] of replayed.mappings.entries()) {
      await this.#mappings.append(mapping.loadSeq, mapping);
      requireEvidence(index + 1 === this.#mappings.rowCount, 'REPORT_SIZE', 'Mapping spill is inconsistent');
    }
    const counts = this.#metrics.counts;
    const coverage = this.#metrics.coverage();
    const metrics = this.#metrics.metrics();
    const lanes = replayed.lanes;
    const reportMeta = {
      workload: this.#workload,
      evidence: replayed.evidence,
      counts,
      coverage,
      lanes,
    };

    await Promise.all([
      this.#calls.finalize(),
      this.#diagnostics.finalize(),
      this.#mappings.finalize(),
    ]);

    const hasher = new CanonicalHasher();
    await hashReport(hasher, {
      workload: this.#workload,
      evidence: replayed.evidence,
      mappings: this.#mappings.rows(),
      calls: this.#calls.rows(),
      diagnostics: this.#diagnostics.rows(),
      lanes,
      counts,
      coverage,
      metrics,
    });
    // The v1 digest covers the report JSON plus its trailing newline.
    const reportBytes = hasher.bytes;
    requireEvidence(reportBytes < MAX_REPORT_BYTES, 'REPORT_SIZE', 'Report exceeds archive limit');
    const digest = hasher.digest();
    const parts = {
      calls: { rows: this.#calls.rowCount, dataBytes: this.#calls.bytes },
      diagnostics: { rows: this.#diagnostics.rowCount, dataBytes: this.#diagnostics.bytes },
      mappings: { rows: this.#mappings.rowCount, dataBytes: this.#mappings.bytes },
    };
    return {
      session: this.#session,
      digest,
      reportBytes,
      reportMeta,
      metrics,
      parts,
    };
  }

  // Move finalized parts out of staging into the committed session directory.
  async commitParts(targetDir) {
    await mkdir(targetDir, { recursive: true });
    const result = {};
    for (const part of [this.#calls, this.#diagnostics, this.#mappings]) {
      result[part.name] = await part.publish(targetDir);
    }
    return result;
  }

  async abandon() {
    for (const part of [this.#calls, this.#diagnostics, this.#mappings]) {
      if (part) await part.close().catch(() => {});
    }
    await rm(this.#stagingDir, { recursive: true, force: true });
  }

  // Called after parts have been published (renamed) into a session dir.
  async cleanup() {
    await rm(this.#stagingDir, { recursive: true, force: true });
  }
}

// Memory-bounded replay used by the audit path. Streams the capture into spill
// parts exactly like ingest, then exposes the finalized parts and the compact
// scalar summary. The caller disposes the staging directory when done.
export async function replayToParts(stagingDir, { capture, catalog, workload }) {
  const artifacts = await loadCatalog(catalog);
  const builder = new IngestBuilder(stagingDir, workload, artifacts);
  await builder.prepare();
  let evidence;
  try {
    evidence = await builder.readCaptureFile(capture);
    const finished = await builder.finish(evidence);
    return { builder, ...finished };
  } catch (error) {
    await builder.abandon().catch(() => {});
    throw error;
  }
}
