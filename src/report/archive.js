import { randomUUID } from 'node:crypto';
import {
  access, link, mkdir, open, readdir, rm,
} from 'node:fs/promises';
import { join } from 'node:path';
import { SESSION_ID } from '../capture/wire.js';
import { readBoundedFile } from '../elf/catalog.js';
import { requireEvidence } from '../errors.js';
import {
  INLINE_REPORT_LIMIT, MAX_REPORT_BYTES, envelope, parseEnvelope,
} from './envelope.js';
import { SessionArchive } from './session.js';

function indexOfReport(root, session) {
  requireEvidence(typeof session === 'string' && SESSION_ID.test(session), 'SESSION', 'Invalid archive session identifier');
  return join(root, session + '.json');
}

function sessionDir(root, session) {
  requireEvidence(typeof session === 'string' && SESSION_ID.test(session), 'SESSION', 'Invalid archive session identifier');
  return join(root, session);
}

async function syncDirectory(root) {
  if (process.platform === 'win32') return;
  const directory = await open(root, 'r');
  try {
    await directory.sync();
  } finally {
    await directory.close();
  }
}

async function exists(path) {
  try {
    await access(path);
    return true;
  } catch (error) {
    if (error.code === 'ENOENT') return false;
    throw error;
  }
}

// Staging directories are dotfiles named .<token>-staging-<suffix>, where the
// token is the session id once known, otherwise "pending".
const STAGING_PATTERN = /^\.[a-z0-9]{6,32}-staging-[a-z0-9-]+$/u;
// Legacy single-file staging tempfiles: .<session>-<uuid>.tmp
const TMP_PATTERN = /^\.[a-f0-9]{32}-.+\.tmp$/u;

export class Archive {
  constructor(root) {
    this.root = root;
  }

  // Returns either a parsed v1 envelope (full report in memory) or an opened
  // v2 SessionArchive (detail rows stay on disk until a page is requested).
  async read(session) {
    const filePath = indexOfReport(this.root, session);
    const dirPath = sessionDir(this.root, session);
    const [fileThere, dirThere] = await Promise.all([exists(filePath), exists(dirPath)]);
    if (fileThere) {
      return parseEnvelope(await readBoundedFile(filePath, MAX_REPORT_BYTES), session);
    }
    if (dirThere) return SessionArchive.open(dirPath, session);
    const error = new Error('No archived session');
    error.code = 'ENOENT';
    throw error;
  }

  // Legacy entry point for small in-memory reports and existing tests.
  async store(report) {
    const session = report.evidence.session;
    const path = indexOfReport(this.root, session);
    const { bytes, digest } = envelope(report);
    await mkdir(this.root, { recursive: true });
    const staged = join(this.root, '.' + session + '-' + randomUUID() + '.tmp');
    const pending = await open(staged, 'wx', 0o600);
    try {
      try {
        await pending.writeFile(bytes);
        await pending.sync();
      } finally {
        await pending.close();
      }
      try {
        await link(staged, path);
      } catch (error) {
        if (error.code !== 'EEXIST') throw error;
        const prior = await this.read(session);
        requireEvidence(
          prior.digest === digest,
          'SESSION_COLLISION', 'Session already has a different sealed report',
          { session },
        );
        await syncDirectory(this.root);
        return { session, digest, reused: true };
      }
      await syncDirectory(this.root);
      return { session, digest, reused: false };
    } finally {
      await rm(staged, { force: true });
    }
  }

  // Commits a finished streaming ingest. Snapshots small enough to hold
  // comfortably in memory keep the original single-file v1 layout, so older
  // receipts and tooling keep working unchanged; larger ones use the v2
  // directory of spill parts. Both share the identical v1 receipt digest.
  async commitStreaming(builder, finished) {
    const { session, digest, reportBytes, reportMeta, metrics } = finished;
    await mkdir(this.root, { recursive: true });
    const finalDir = sessionDir(this.root, session);
    const filePath = indexOfReport(this.root, session);

    if (reportBytes < INLINE_REPORT_LIMIT) {
      const report = await this.#assembleInlineReport(builder, finished);
      return this.store(report);
    }

    const [fileThere, dirThere] = await Promise.all([exists(filePath), exists(finalDir)]);
    if (fileThere || dirThere) {
      const prior = await this.read(session);
      requireEvidence(
        prior.digest === digest,
        'SESSION_COLLISION', 'Session already has a different sealed report',
        { session },
      );
      await builder.abandon();
      await syncDirectory(this.root);
      return { session, digest, reused: true };
    }

    const published = await builder.commitParts(finalDir);
    const parts = {};
    for (const name of Object.keys(published)) {
      parts[name] = { ...finished.parts[name], ...published[name] };
    }
    await SessionArchive.create({
      dir: finalDir,
      reportMeta,
      metrics,
      digest,
      reportBytes,
      parts,
    });
    await builder.cleanup();
    await syncDirectory(this.root);
    return { session, digest, reused: false };
  }

  // Reconstructs the exact v1 report object for small streaming ingests so the
  // single-file archive bytes (and receipt) match the original implementation.
  async #assembleInlineReport(builder, finished) {
    const { reportMeta, metrics } = finished;
    const spillovers = builder.spilloverParts;
    const [mappings, calls, diagnostics] = await Promise.all([
      drainRows(spillovers.mappings),
      drainRows(spillovers.calls),
      drainRows(spillovers.diagnostics),
    ]);
    await builder.abandon();
    return {
      workload: reportMeta.workload,
      evidence: reportMeta.evidence,
      mappings,
      calls,
      diagnostics,
      lanes: reportMeta.lanes,
      counts: reportMeta.counts,
      coverage: reportMeta.coverage,
      metrics,
    };
  }

  // Removes staging directories and single-file staging tempfiles left by an
  // interrupted or failed ingest. Both are dotfiles and can never be a
  // committed session, so removing them makes a retry safe.
  async sweepStaging() {
    let entries;
    try {
      entries = await readdir(this.root, { withFileTypes: true });
    } catch (error) {
      if (error.code === 'ENOENT') return;
      throw error;
    }
    await Promise.all(entries.map(async entry => {
      if (entry.isDirectory() && STAGING_PATTERN.test(entry.name)) {
        await rm(join(this.root, entry.name), { recursive: true, force: true });
      } else if (entry.isFile() && TMP_PATTERN.test(entry.name)) {
        await rm(join(this.root, entry.name), { force: true });
      }
    }));
  }

  async list() {
    let entries;
    try {
      entries = await readdir(this.root, { withFileTypes: true });
    } catch (error) {
      if (error.code === 'ENOENT') return [];
      throw error;
    }
    const names = [];
    for (const entry of entries) {
      if (entry.name.startsWith('.')) continue;
      if (entry.isFile()) {
        const session = entry.name.slice(0, -5);
        if (entry.name.endsWith('.json') && SESSION_ID.test(session)) names.push(session);
      } else if (entry.isDirectory() && SESSION_ID.test(entry.name)) {
        names.push(entry.name);
      }
    }
    return names.sort();
  }
}

async function drainRows(part) {
  const rows = [];
  for await (const row of part.rows()) rows.push(row);
  return rows;
}
