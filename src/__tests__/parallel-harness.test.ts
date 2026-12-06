import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  ParallelSpokeOutputSchema,
  WORK_PACKAGES,
  executeParallelHarness,
} from '../parallel-harness.js';

type WorkPackage = (typeof WORK_PACKAGES)[number];

function makeSpokeResult(slug: string, tokensIn: number, tokensOut: number, durationMs: number) {
  return {
    slug,
    envelope: {
      telemetry: {
        tokensConsumedInput: tokensIn,
        tokensConsumedOutput: tokensOut,
        executionDurationMs: durationMs,
      },
    },
  };
}

// ---------------------------------------------------------------------------
// FR5.1 — ParallelSpokeOutputSchema validation
// ---------------------------------------------------------------------------

describe('ParallelSpokeOutputSchema', () => {
  it('accepts a well-formed spoke payload', () => {
    const payload = {
      sectionSlug: 'api-reference',
      optimizedBullets: [
        {
          sourceRowId: 'WORK-01',
          optimizedText: 'Led 40+ engineers across 3 product lines.',
          metricsUtilized: ['40+'],
        },
      ],
      executionMetrics: { validationPassed: true, rulesViolated: [] },
    };
    const result = ParallelSpokeOutputSchema.safeParse(payload);
    assert.ok(
      result.success,
      `Schema rejected a valid payload: ${JSON.stringify(!result.success ? result.error.issues : [])}`,
    );
  });

  it('rejects a payload missing sectionSlug', () => {
    const payload = {
      optimizedBullets: [],
      executionMetrics: { validationPassed: true, rulesViolated: [] },
    };
    const result = ParallelSpokeOutputSchema.safeParse(payload);
    assert.ok(!result.success, 'Schema should have rejected a payload missing sectionSlug');
  });
});

// ---------------------------------------------------------------------------
// FR1.3 — status-report carries the fault-injection sentinel
// ---------------------------------------------------------------------------

describe('WORK_PACKAGES', () => {
  it('contains exactly 5 work packages', () => {
    assert.strictEqual(WORK_PACKAGES.length, 5);
  });

  it('status-report matrix is the fault-injection sentinel', () => {
    const qal = WORK_PACKAGES.find((p) => p.slug === 'status-report');
    assert.ok(qal !== undefined, 'status-report entry must exist');
    assert.strictEqual(qal.matrix, 'TRIGGER_CRITICAL_FAULT_INJECTOR');
  });
});

// ---------------------------------------------------------------------------
// FR2 — STRICT_HALT: Promise.all short-circuits and propagates the error
// ---------------------------------------------------------------------------

describe('STRICT_HALT mode', () => {
  it('rejects when a spoke throws and writes zero telemetry', async () => {
    const writtenPaths: string[] = [];
    const writeStub = (path: string, _data: string, _enc: 'utf8') => {
      writtenPaths.push(path);
    };

    // Put all 5 in one batch; status-report throws
    const runner = async (pkg: WorkPackage) => {
      if (pkg.slug === 'status-report') {
        throw new Error('Simulated Provider Server Error (HTTP 500) / Network Timeout.');
      }
      return makeSpokeResult(pkg.slug, 50, 30, 100);
    };

    await assert.rejects(
      () =>
        executeParallelHarness('STRICT_HALT', {
          spokeRunner: runner,
          writeFile: writeStub,
          settings: { maxConcurrency: 5, staggerMs: 0 },
        }),
      /Simulated Provider Server Error/,
    );

    assert.ok(
      !writtenPaths.some((p) => p.includes('parallel-test-results')),
      'STRICT_HALT must not write parallel-test-results.md',
    );
  });
});

// ---------------------------------------------------------------------------
// FR3 / FR4 — GRACEFUL_ISOLATION: accumulate telemetry, write report
// ---------------------------------------------------------------------------

describe('GRACEFUL_ISOLATION mode', () => {
  it('accumulates telemetry from fulfilled spokes and tracks max duration', async () => {
    let capturedReport = '';
    const writeStub = (path: string, data: string, _enc: 'utf8') => {
      if (path.includes('parallel-test-results')) capturedReport = data;
    };

    // status-report fails; other 4 succeed with distinct values
    const telemetry: Record<string, [number, number, number]> = {
      'api-reference': [100, 80, 200],
      'release-notes': [150, 60, 350],
      'onboarding-guide': [80, 40, 150],
      'faq': [120, 70, 250],
    };

    const runner = async (pkg: WorkPackage) => {
      if (pkg.slug === 'status-report') throw new Error('intentional fault');
      const [i, o, d] = telemetry[pkg.slug] ?? [50, 25, 100];
      return makeSpokeResult(pkg.slug, i, o, d);
    };

    // Single batch (maxConcurrency=5) — mirrors original flat fan-out behaviour
    await executeParallelHarness('GRACEFUL_ISOLATION', {
      spokeRunner: runner,
      writeFile: writeStub,
      settings: { maxConcurrency: 5, staggerMs: 0 },
    });

    assert.ok(capturedReport.length > 0, 'parallel-test-results.md must be written');
    // 100+150+80+120 = 450 input; 80+60+40+70 = 250 output; max 350ms
    assert.ok(capturedReport.includes('450'), 'Total input tokens should be 450');
    assert.ok(capturedReport.includes('350'), 'Max duration should be 350ms');
    assert.ok(capturedReport.includes('intentional fault'), 'Rejected spoke error must appear in report');
  });

  it('does not throw when all spokes reject in GRACEFUL_ISOLATION', async () => {
    const writeStub = (_path: string, _data: string, _enc: 'utf8') => {};
    const runner = async (_pkg: WorkPackage) => {
      throw new Error('all fail');
    };

    await assert.doesNotReject(() =>
      executeParallelHarness('GRACEFUL_ISOLATION', {
        spokeRunner: runner,
        writeFile: writeStub,
        settings: { maxConcurrency: 5, staggerMs: 0 },
      }),
    );
  });
});

// ---------------------------------------------------------------------------
// FR-CONCURRENCY-LIMIT — Batch slice bounded by max_concurrent_spokes
// ---------------------------------------------------------------------------

describe('FR-CONCURRENCY-LIMIT', () => {
  it('resets batchIndex per sliding window, producing N-bounded delay patterns', async () => {
    const delayedMs: number[] = [];
    const mockDelay = async (ms: number) => {
      delayedMs.push(ms);
    };
    const runner = async (pkg: WorkPackage) => makeSpokeResult(pkg.slug, 10, 5, 10);

    // maxConcurrency=2 → batches of [2, 2, 1] over 5 packages
    // batchIndex resets each window: each 2-spoke batch fires one 100ms delay
    await executeParallelHarness('GRACEFUL_ISOLATION', {
      spokeRunner: runner,
      writeFile: () => {},
      delayFn: mockDelay,
      settings: { maxConcurrency: 2, staggerMs: 100 },
    });

    // Two batches of size 2 → two delay calls at batchIndex=1 each
    assert.deepStrictEqual(
      delayedMs,
      [100, 100],
      'batchIndex resets per window; each 2-spoke batch fires one 100ms delay',
    );
  });
});

// ---------------------------------------------------------------------------
// FR-STAGGER-JITTER — Index-based delay = batchIndex * staggerMs
// ---------------------------------------------------------------------------

describe('FR-STAGGER-JITTER', () => {
  it('delays spokes by batchIndex * staggerMs within a batch', async () => {
    const delayedMs: number[] = [];
    const mockDelay = async (ms: number) => {
      delayedMs.push(ms);
    };
    const runner = async (pkg: WorkPackage) => makeSpokeResult(pkg.slug, 10, 5, 10);

    // Single batch of all 5 (maxConcurrency=5), staggerMs=250
    // index 0 → no delay; 1→250; 2→500; 3→750; 4→1000
    await executeParallelHarness('GRACEFUL_ISOLATION', {
      spokeRunner: runner,
      writeFile: () => {},
      delayFn: mockDelay,
      settings: { maxConcurrency: 5, staggerMs: 250 },
    });

    assert.deepStrictEqual(
      delayedMs,
      [250, 500, 750, 1000],
      'Delays must be batchIndex * 250ms for indices 1 through 4',
    );
  });
});

// ---------------------------------------------------------------------------
// FR-METRIC-ACCUMULATION — Token counters persist across batch windows
// ---------------------------------------------------------------------------

describe('FR-METRIC-ACCUMULATION', () => {
  it('accumulates token counts sequentially across multiple batch windows', async () => {
    let capturedReport = '';
    const writeStub = (path: string, data: string, _enc: 'utf8') => {
      if (path.includes('parallel-test-results')) capturedReport = data;
    };

    // All 5 spokes succeed (runner never throws)
    const runner = async (pkg: WorkPackage) => makeSpokeResult(pkg.slug, 50, 25, 100);

    // maxConcurrency=2 → batches of [2, 2, 1]; totals must span all 3 windows
    // Expected: 5 * 50 = 250 in, 5 * 25 = 125 out
    await executeParallelHarness('GRACEFUL_ISOLATION', {
      spokeRunner: runner,
      writeFile: writeStub,
      settings: { maxConcurrency: 2, staggerMs: 0 },
    });

    assert.ok(
      capturedReport.includes('250'),
      'Input tokens must accumulate across batch windows to 5*50=250',
    );
    assert.ok(
      capturedReport.includes('125'),
      'Output tokens must accumulate across batch windows to 5*25=125',
    );
  });
});
