import { requireEvidence } from '../errors.js';

export function summaryOf({ report, digest }) {
  const { workload, evidence, counts, coverage, lanes, mappings, metrics } = report;
  return {
    digest,
    workload,
    evidence,
    counts,
    coverage,
    lanes,
    mappingCount: mappings.length,
    metrics,
  };
}

// Summary for a disk-backed v2 session: rows never need to be loaded.
export function summaryOfSession(session) {
  const view = session.report;
  return {
    digest: session.digest,
    workload: view.workload,
    evidence: view.evidence,
    counts: view.counts,
    coverage: view.coverage,
    lanes: view.lanes,
    mappingCount: view.mappingCount,
    metrics: view.metrics,
  };
}

function validatePage(view, { lane, after = 0, limit = 50 }) {
  requireEvidence(
    Number.isSafeInteger(after) && after >= 0 && Number.isSafeInteger(limit) && limit >= 1 && limit <= 500,
    'QUERY', 'Invalid page cursor or result limit',
  );
  requireEvidence(
    lane === undefined || (Number.isInteger(lane) && lane >= 1 && lane <= 0xffff),
    'QUERY', 'Invalid lane filter',
  );
  requireEvidence(
    ['calls', 'mappings', 'diagnostics'].includes(view) && (view !== 'mappings' || lane === undefined),
    'QUERY', 'Invalid archive view or lane filter',
  );
}

function seqKey(view) {
  return view === 'calls' ? 'entrySeq' : view === 'mappings' ? 'loadSeq' : 'seq';
}

function pageStart(rows, after, getSeq) {
  let left = 0;
  let right = rows.length;
  while (left < right) {
    const middle = Math.floor((left + right) / 2);
    if (getSeq(rows[middle]) <= after) left = middle + 1;
    else right = middle;
  }
  return left;
}

// In-memory pagination over a parsed v1 envelope report.
export function pageOf({ report, digest }, view, options = {}) {
  validatePage(view, options);
  const { lane, after = 0, limit = 50 } = options;
  const getSeq = view === 'calls' ? row => row.entrySeq
    : view === 'mappings' ? row => row.loadSeq : row => row.seq;
  const source = report[view];
  const result = [];
  let nextAfter = null;
  for (let i = pageStart(source, after, getSeq); i < source.length; i += 1) {
    const row = source[i];
    if (lane !== undefined && row.lane !== lane) continue;
    if (result.length >= limit && getSeq(row) !== getSeq(result.at(-1))) {
      nextAfter = getSeq(result.at(-1));
      break;
    }
    result.push(row);
  }
  return {
    session: report.evidence.session,
    digest,
    view,
    ...(lane === undefined ? {} : { lane }),
    nextAfter,
    items: result,
  };
}

function lowerBoundIndex(reader, after) {
  let left = 0;
  let right = reader.length;
  while (left < right) {
    const middle = Math.floor((left + right) / 2);
    if (reader.seqAt(middle) <= after) left = middle + 1;
    else right = middle;
  }
  return left;
}

// Disk-backed pagination over a v2 session part. Produces the exact same page
// shape and grouping rules as pageOf, including same-sequence diagnostics.
export async function pageOfSession(session, view, options = {}) {
  validatePage(view, options);
  const { lane, after = 0, limit = 50 } = options;
  const reader = await session.part(view);
  const key = seqKey(view);
  const items = [];
  let nextAfter = null;
  let position = lowerBoundIndex(reader, after);
  let lastSeq = null;
  while (position < reader.length) {
    const seq = reader.seqAt(position);
    const row = await reader.rowAt(position);
    position += 1;
    if (lane !== undefined && row.lane !== lane) continue;
    if (items.length >= limit && seq !== lastSeq) {
      nextAfter = lastSeq;
      break;
    }
    items.push(row);
    lastSeq = seq;
  }
  return {
    session: session.session,
    digest: session.digest,
    view,
    ...(lane === undefined ? {} : { lane }),
    nextAfter,
    items,
  };
}
