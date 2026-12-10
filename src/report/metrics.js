import { requireEvidence } from '../errors.js';

function ordered(left, right) {
  return left < right ? -1 : left > right ? 1 : 0;
}

function groupOrder(left, right) {
  return ordered(left.component, right.component)
    || ordered(left.symbol, right.symbol)
    || ordered(left.artifact, right.artifact)
    || ordered(BigInt(left.start), BigInt(right.start));
}

function newMetric(resolution) {
  const { artifact, component, symbol } = resolution;
  return {
    artifact,
    component,
    symbol: symbol.name,
    start: symbol.start,
    end: symbol.end,
    complete: 0,
    incomplete: 0,
    inclusive: 0n,
    exclusive: 0n,
    minimum: null,
    maximum: null,
  };
}

function accumulate(group, call) {
  if (call.status !== 'complete') {
    group.incomplete += 1;
    return;
  }
  const inclusive = BigInt(call.inclusiveNs);
  group.complete += 1;
  group.inclusive += inclusive;
  group.exclusive += BigInt(call.exclusiveNs);
  if (group.minimum === null || inclusive < group.minimum) group.minimum = inclusive;
  if (group.maximum === null || inclusive > group.maximum) group.maximum = inclusive;
}

// Incremental equivalent of projectMetrics: one call/diagnostic at a time,
// without retaining the full call list.
export class MetricAccumulator {
  #groups = new Map();
  #notices = new Map();
  counts = {
    calls: 0,
    complete: 0,
    incomplete: 0,
    unresolved: 0,
    unresolvedComplete: 0,
  };

  observeCall(call) {
    const { resolution } = call;
    this.counts.calls += 1;
    this.counts[call.status === 'complete' ? 'complete' : 'incomplete'] += 1;
    if (resolution.status !== 'resolved') {
      this.counts.unresolved += 1;
      if (call.status === 'complete') this.counts.unresolvedComplete += 1;
      return;
    }
    const key = JSON.stringify([
      resolution.component,
      resolution.artifact,
      resolution.symbol.name,
      resolution.symbol.start,
      resolution.symbol.end,
    ]);
    let group = this.#groups.get(key);
    if (!group) {
      group = newMetric(resolution);
      this.#groups.set(key, group);
    }
    accumulate(group, call);
  }

  notice(code) {
    this.#notices.set(code, (this.#notices.get(code) ?? 0) + 1);
  }

  metrics() {
    return [...this.#groups.values()]
      .sort(groupOrder)
      .map(({ inclusive, exclusive, minimum, maximum, ...identity }) => ({
        ...identity,
        inclusiveNs: inclusive.toString(),
        exclusiveNs: exclusive.toString(),
        minInclusiveNs: minimum?.toString() ?? null,
        maxInclusiveNs: maximum?.toString() ?? null,
      }));
  }

  coverage() {
    return {
      state: this.#notices.size === 0 ? 'complete' : 'qualified',
      notices: [...this.#notices].sort(([a], [b]) => ordered(a, b))
        .map(([code, count]) => ({ code, count })),
    };
  }
}

export function projectMetrics(replay) {
  const accumulator = new MetricAccumulator();
  for (const call of replay.calls) accumulator.observeCall(call);
  for (const diagnostic of replay.diagnostics) accumulator.notice(diagnostic.code);
  return {
    ...replay,
    counts: accumulator.counts,
    coverage: accumulator.coverage(),
    metrics: accumulator.metrics(),
  };
}

function byLogicalSymbol(metrics) {
  const bySymbol = new Map();
  for (const metric of metrics) {
    const key = JSON.stringify([metric.component, metric.symbol]);
    let candidates = bySymbol.get(key);
    if (!candidates) {
      candidates = [];
      bySymbol.set(key, candidates);
    }
    candidates.push(metric);
  }
  return bySymbol;
}

function greatestCommonDivisor(left, right) {
  let a = left < 0n ? -left : left;
  let b = right;
  while (b !== 0n) {
    const remainder = a % b;
    a = b;
    b = remainder;
  }
  return a;
}

function meanDifference(before, after, field) {
  const baseCount = BigInt(before.complete);
  const candidateCount = BigInt(after.complete);
  const num = BigInt(after[field]) * baseCount - BigInt(before[field]) * candidateCount;
  const den = baseCount * candidateCount;
  const gcd = greatestCommonDivisor(num, den);
  return {
    numeratorNs: (num / gcd).toString(),
    denominator: (den / gcd).toString(),
  };
}

function compareGroup(before, after, canCompare) {
  if (before.length > 1 || after.length > 1) return { status: 'ambiguous-identity' };
  if (!canCompare) return { status: 'evidence-limited' };
  if (!before.length) return { status: 'newly-observed' };
  if (!after.length) return { status: 'evidence-limited' };
  if (!before[0].complete || !after[0].complete) return { status: 'evidence-limited' };
  return {
    status: 'comparable',
    meanInclusiveDelta: meanDifference(before[0], after[0], 'inclusiveNs'),
    meanExclusiveDelta: meanDifference(before[0], after[0], 'exclusiveNs'),
  };
}

export function compareReports(baseline, candidate) {
  requireEvidence(
    baseline.workload === candidate.workload && baseline.evidence.clock === candidate.evidence.clock,
    'INCOMPARABLE_CONTEXT', 'Both capture reports need the same workload and clock contract',
  );
  const baseGroups = byLogicalSymbol(baseline.metrics);
  const candidateGroups = byLogicalSymbol(candidate.metrics);
  const keys = new Set([...baseGroups.keys(), ...candidateGroups.keys()]);
  const canCompare = baseline.coverage.state === 'complete' && candidate.coverage.state === 'complete';
  const groups = [...keys].sort(ordered).map(key => {
    const [component, symbol] = JSON.parse(key);
    const before = baseGroups.get(key) ?? [];
    const after = candidateGroups.get(key) ?? [];
    return { component, symbol, before, after, ...compareGroup(before, after, canCompare) };
  });
  return {
    workload: baseline.workload,
    clock: baseline.evidence.clock,
    baseline: { session: baseline.evidence.session, coverage: baseline.coverage },
    candidate: { session: candidate.evidence.session, coverage: candidate.coverage },
    groups,
  };
}
