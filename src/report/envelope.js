import { sha256, SHA256 } from '../capture/wire.js';
import { requireEvidence } from '../errors.js';

export const ARCHIVE_FORMAT = 'lensline-report-v1';
export const ARCHIVE_FORMAT_V2 = 'lensline-session-v2';
export const MAX_REPORT_BYTES = 192 * 1024 * 1024;

// Small enough that keeping a complete report in memory is comfortably within
// the 192 MiB process budget; larger snapshots use the disk-backed v2 layout.
// The override exists for constrained-site tuning and integration tests.
export const INLINE_REPORT_LIMIT = Number.isSafeInteger(Number(process.env.LENSLINE_INLINE_LIMIT))
  ? Number(process.env.LENSLINE_INLINE_LIMIT)
  : 4 * 1024 * 1024;

function jsonBytes(value) {
  return Buffer.from(JSON.stringify(value) + '\n', 'utf8');
}

export function envelope(report) {
  const reportBytes = jsonBytes(report);
  requireEvidence(reportBytes.length < MAX_REPORT_BYTES, 'REPORT_SIZE', 'Report exceeds archive limit');
  const digest = sha256(reportBytes);
  const prefix = Buffer.from('{"format":"' + ARCHIVE_FORMAT + '","digest":"' + digest + '","report":');
  const suffix = Buffer.from('}\n');
  const bytes = Buffer.concat([prefix, reportBytes.subarray(0, -1), suffix]);
  requireEvidence(bytes.length <= MAX_REPORT_BYTES, 'REPORT_SIZE', 'Report exceeds archive limit');
  return { bytes, digest, reportBytes: reportBytes.length };
}

export function parseEnvelope(bytes, session) {
  let item;
  try {
    item = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(bytes));
  } catch {
    requireEvidence(false, 'ARCHIVE_FORMAT', 'Cannot decode archived report as UTF-8 JSON');
  }
  requireEvidence(
    item?.format === ARCHIVE_FORMAT && typeof item.digest === 'string' && SHA256.test(item.digest)
      && item.report?.evidence?.session === session
      && typeof item.report?.workload === 'string'
      && Array.isArray(item.report.mappings) && Array.isArray(item.report.calls)
      && Array.isArray(item.report.metrics) && Array.isArray(item.report.diagnostics)
      && Array.isArray(item.report.lanes),
    'ARCHIVE_FORMAT', 'Invalid snapshot envelope or session mismatch',
  );
  const encoded = envelope(item.report);
  requireEvidence(
    item.digest === encoded.digest && bytes.equals(encoded.bytes),
    'ARCHIVE_DIGEST', 'Archived report failed its integrity check',
  );
  return item;
}
