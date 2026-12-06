/**
 * Smoke runner: exercises GRACEFUL_ISOLATION with synthetic telemetry so the
 * report is written to disk without a live API key.
 *
 * Run: npm run smoke
 * Output: parallel-test-results.md (in the directory you run from)
 */
import { writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { executeParallelHarness, WORK_PACKAGES } from './parallel-harness.js';

type WorkPackage = (typeof WORK_PACKAGES)[number];

const FAKE_TELEMETRY: Record<
  string,
  { tokensIn: number; tokensOut: number; durationMs: number }
> = {
  'api-reference': { tokensIn: 312, tokensOut: 187, durationMs: 1420 },
  'release-notes':   { tokensIn: 284, tokensOut: 201, durationMs: 1180 },
  'onboarding-guide':    { tokensIn: 259, tokensOut: 163, durationMs: 980  },
  'faq':     { tokensIn: 301, tokensOut: 194, durationMs: 1310 },
};

const outputPath = resolve(process.cwd(), 'parallel-test-results.md');

console.log('Smoke runner — GRACEFUL_ISOLATION with synthetic telemetry');
console.log(`Output → ${outputPath}\n`);

await executeParallelHarness('GRACEFUL_ISOLATION', {
  spokeRunner: async (pkg: WorkPackage) => {
    const t = FAKE_TELEMETRY[pkg.slug];
    if (!t) {
      // status-report has no fake entry → simulate the fault-injection rejection
      throw new Error('Simulated Provider Server Error (HTTP 500) / Network Timeout.');
    }
    // Simulate a small fraction of real network latency
    await new Promise((r) => setTimeout(r, Math.round(t.durationMs * 0.05)));
    return {
      slug: pkg.slug,
      envelope: {
        telemetry: {
          tokensConsumedInput: t.tokensIn,
          tokensConsumedOutput: t.tokensOut,
          executionDurationMs: t.durationMs,
        },
      },
    };
  },
  writeFile: (path, data, enc) => {
    writeFileSync(path, data, enc);
    console.log(`\nReport written to: ${path}`);
  },
});
