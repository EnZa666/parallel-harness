import * as fs from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import * as dotenv from 'dotenv';
import { z } from 'zod';
import { ForgeGatewayError, GatewayConfigLoader } from 'llm-gateway';

const __dirname = dirname(fileURLToPath(import.meta.url));

dotenv.config({ path: resolve(__dirname, '..', '.env') });

// FR5.1 — Shared schema for every parallel spoke's structured output
export const ParallelSpokeOutputSchema = z.object({
  sectionSlug: z.string().describe('The unique string identifier of the document section being processed.'),
  optimizedBullets: z.array(
    z.object({
      sourceRowId: z.string(),
      optimizedText: z.string(),
      metricsUtilized: z.array(z.string()),
    }),
  ),
  executionMetrics: z.object({
    validationPassed: z.boolean(),
    rulesViolated: z.array(z.string()),
  }),
});

export type ParallelSpokeOutput = z.infer<typeof ParallelSpokeOutputSchema>;

// FR1.1 — 5 work packages feeding the sliding-window concurrency pool
export const WORK_PACKAGES = [
  {
    slug: 'api-reference',
    criteria: 'Accurate, complete endpoint descriptions',
    matrix:
      '| Row ID | Item Text | Metrics | Notes |\n| API-01 | Lists all orders for an account. | ["200 per page"] | ["Present tense only"] |',
  },
  {
    slug: 'release-notes',
    criteria: 'Clear, user-facing change summaries',
    matrix:
      '| Row ID | Item Text | Metrics | Notes |\n| REL-02 | Faster search results. | ["sub-100ms"] | ["No internal jargon"] |',
  },
  {
    slug: 'onboarding-guide',
    criteria: 'Step-by-step clarity for new users',
    matrix:
      '| Row ID | Item Text | Metrics | Notes |\n| ONB-03 | Create an account and verify the email. | ["3 steps"] | ["Plain language"] |',
  },
  {
    slug: 'faq',
    criteria: 'Concise answers to common questions',
    matrix:
      '| Row ID | Item Text | Metrics | Notes |\n| FAQ-04 | How to reset a password. | ["2 minutes"] | ["Link to the help page"] |',
  },
  {
    // FR1.3 — fault-injection sentinel: causes this spoke promise to reject
    slug: 'status-report',
    criteria: 'Accurate summary of current system status',
    matrix: 'TRIGGER_CRITICAL_FAULT_INJECTOR',
  },
] as const;

type WorkPackage = (typeof WORK_PACKAGES)[number];

export type SpokeResult = {
  slug: string;
  envelope: {
    telemetry: {
      tokensConsumedInput: number;
      tokensConsumedOutput: number;
      executionDurationMs: number;
    };
  };
};

const defaultDelay = (ms: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, ms));

const defaultWriteFile = (path: string, data: string, encoding: 'utf8'): void => {
  fs.writeFileSync(path, data, encoding);
};

export interface HarnessOptions {
  spokeRunner?: (pkg: WorkPackage) => Promise<SpokeResult>;
  writeFile?: (path: string, data: string, encoding: 'utf8') => void;
  delayFn?: (ms: number) => Promise<void>;
  settings?: {
    maxConcurrency?: number;
    staggerMs?: number;
  };
}

// Exported for test injection; production defaults read from agents.json
export async function executeParallelHarness(
  mode: 'STRICT_HALT' | 'GRACEFUL_ISOLATION',
  options: HarnessOptions = {},
): Promise<void> {
  const { spokeRunner, writeFile = defaultWriteFile, delayFn = defaultDelay, settings } = options;

  // Load concurrency settings: injected override takes precedence over agents.json
  let maxConcurrency: number;
  let staggerMs: number;

  if (settings?.maxConcurrency !== undefined || settings?.staggerMs !== undefined) {
    maxConcurrency = settings.maxConcurrency ?? 3;
    staggerMs = settings.staggerMs ?? 250;
  } else {
    const agentsPath = resolve(__dirname, '..', 'agents.json');
    const rawConfig = JSON.parse(fs.readFileSync(agentsPath, 'utf8')) as {
      orchestrator_settings?: {
        max_concurrent_spokes?: number;
        default_stagger_jitter_ms?: number;
      };
    };
    maxConcurrency = rawConfig.orchestrator_settings?.max_concurrent_spokes ?? 3;
    staggerMs = rawConfig.orchestrator_settings?.default_stagger_jitter_ms ?? 250;
  }

  console.log(`\n${'='.repeat(50)}`);
  console.log(`🚀 STARTING THROTTLED HARNESS RUN (MODE: ${mode})`);
  console.log(`   Concurrency: ${maxConcurrency} | Stagger: ${staggerMs}ms`);
  console.log(`${'='.repeat(50)}`);

  // Build production spoke runner when no injection provided
  let activeRunner: (pkg: WorkPackage) => Promise<SpokeResult>;

  if (spokeRunner) {
    activeRunner = spokeRunner;
  } else {
    const agentsPath = resolve(__dirname, '..', 'agents.json');
    const loader = await GatewayConfigLoader.fromFile(agentsPath);
    const genericOptimizer = loader.get('parallel-spoke-optimizer');

    activeRunner = async (pkg: WorkPackage) => {
      // FR1.3 — fault injection
      if (pkg.matrix === 'TRIGGER_CRITICAL_FAULT_INJECTOR') {
        throw new Error('Simulated Provider Server Error (HTTP 500) / Network Timeout.');
      }
      const result = await genericOptimizer.executeStructuredTask(
        { target_criteria: pkg.criteria, source_matrix: pkg.matrix },
        ParallelSpokeOutputSchema,
      );
      return { slug: pkg.slug, envelope: result };
    };
  }

  let totalInputTokens = 0;
  let totalOutputTokens = 0;
  let maxExecutionDurationMs = 0;
  let logBuffer = `# THROTTLED PIPELINE TELEMETRY RUN REPORT\n\n`;

  const packages = WORK_PACKAGES as readonly WorkPackage[];

  // Sliding window: chunk packages into batches of maxConcurrency
  for (let i = 0; i < packages.length; i += maxConcurrency) {
    const activeBatchSlice = packages.slice(i, i + maxConcurrency);
    console.log(
      `\n📦 Batch [${i}–${i + activeBatchSlice.length - 1}] (${activeBatchSlice.length} spokes)`,
    );

    // FR-STAGGER-JITTER: batchIndex * staggerMs delays stagger requests within each window
    const batchPromises = activeBatchSlice.map(async (pkg, batchIndex) => {
      if (staggerMs > 0 && batchIndex > 0) {
        const structuralDelayMs = batchIndex * staggerMs;
        console.log(`   ⏱️  Staggering [${pkg.slug}] by ${structuralDelayMs}ms`);
        await delayFn(structuralDelayMs);
      }
      return activeRunner(pkg);
    });

    // FR2 — STRICT_HALT: Promise.all short-circuits and propagates error
    if (mode === 'STRICT_HALT') {
      try {
        await Promise.all(batchPromises);
        console.log(`✅ Batch cleared cleanly.`);
      } catch (error) {
        console.error(`🚨 CRITICAL BOUNDARY COLLAPSE: Promise.all short-circuited!`);
        console.error(`Reason: ${error instanceof Error ? error.message : String(error)}`);
        throw error;
      }
    } else {
      // FR3 — GRACEFUL_ISOLATION: allSettled isolates faults; accumulate across all windows
      const settled = await Promise.allSettled(batchPromises);
      logBuffer += `## BATCH [${i}–${i + activeBatchSlice.length - 1}]\n\n`;

      settled.forEach((status, idx) => {
        const currentSlug = activeBatchSlice[idx].slug;

        if (status.status === 'fulfilled') {
          const telemetry = status.value.envelope.telemetry;

          // FR3.2 / FR-METRIC-ACCUMULATION: counters persist across batch windows
          totalInputTokens += telemetry.tokensConsumedInput;
          totalOutputTokens += telemetry.tokensConsumedOutput;
          if (telemetry.executionDurationMs > maxExecutionDurationMs) {
            maxExecutionDurationMs = telemetry.executionDurationMs;
          }

          console.log(`✅ Spoke [${currentSlug}] COMPLETED`);
          logBuffer += `### Spoke: ${currentSlug} (SUCCESS)\n`;
          logBuffer += `- **Input Tokens:** ${telemetry.tokensConsumedInput}\n`;
          logBuffer += `- **Output Tokens:** ${telemetry.tokensConsumedOutput}\n`;
          logBuffer += `- **Duration:** ${telemetry.executionDurationMs}ms\n\n`;
        } else {
          // FR3.3 — log rejection; other spokes in batch continue unaffected
          console.error(`❌ Spoke [${currentSlug}] FAILED gracefully`);
          console.error(
            `   Reason: ${status.reason instanceof Error ? status.reason.message : String(status.reason)}`,
          );
          logBuffer += `### Spoke: ${currentSlug} (FAILED)\n`;
          logBuffer += `- **Error:** ${
            status.reason instanceof Error ? status.reason.message : String(status.reason)
          }\n\n`;
        }
      });
    }
  }

  if (mode === 'GRACEFUL_ISOLATION') {
    // FR4.2 — consolidated summation block
    logBuffer += `## CONCURRENT METRIC SUMMATION\n`;
    logBuffer += `- **Total In-Memory Aggregated Input Tokens:** ${totalInputTokens}\n`;
    logBuffer += `- **Total In-Memory Aggregated Output Tokens:** ${totalOutputTokens}\n`;
    logBuffer += `- **True Pipeline Bottleneck Wall-Clock Time:** ${maxExecutionDurationMs}ms\n`;

    console.log(`\n${'='.repeat(50)}`);
    console.log(`📊 CONSOLIDATED PIPELINE ACCOUNTING SESSION VERDICT`);
    console.log(`${'='.repeat(50)}`);
    console.log(`- Total Input Tokens:  ${totalInputTokens}`);
    console.log(`- Total Output Tokens: ${totalOutputTokens}`);
    console.log(`- Wall-Clock Time:     ${maxExecutionDurationMs}ms`);
    console.log(`${'='.repeat(50)}\n`);

    // FR4.1 — synchronous write guarantees observability before process exit
    writeFile('./parallel-test-results.md', logBuffer, 'utf8');
    console.log("💾 Telemetry report committed to './parallel-test-results.md'");
  }
}

// FR6.1 — both modes run sequentially in a single entry point
async function main(): Promise<void> {
  if (!process.env['API_KEY'] && !process.env['BASE_URL']) {
    console.error(
      'Error: API_KEY and BASE_URL are not set. Copy .env.example to .env and fill in your values.',
    );
    process.exit(1);
  }
  await executeParallelHarness('STRICT_HALT');
  await executeParallelHarness('GRACEFUL_ISOLATION');
}

// Only run when executed directly, not when imported by tests
if (process.argv[1] === fileURLToPath(import.meta.url)) {
  main().catch((err) => {
    if (err instanceof ForgeGatewayError) {
      console.error(`Gateway error [${err.errorCode}]: ${err.message}`);
    } else {
      console.error('Fatal:', err);
    }
    process.exit(1);
  });
}
