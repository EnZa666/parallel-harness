# Parallel Harness

A reference TypeScript implementation of a throttled fan-out: a set of independent work packages is processed in concurrent batches, with a choice of how failures are handled.

## How It Works

1. A list of work packages is split into batches of `max_concurrent_spokes` (default 3). A batch must finish before the next one starts.
2. Within a batch, each package after the first starts a little later than the one before it. The delay is the package's position in the batch multiplied by `default_stagger_jitter_ms` (default 250 ms). This avoids a burst of simultaneous requests.
3. Each package calls the `parallel-spoke-optimizer` agent from [llm-gateway](https://github.com/EnZa666/llm-gateway) and validates the result against a shared Zod schema.
4. The harness runs twice, once in each failure mode:
   - **`STRICT_HALT`:** uses `Promise.all`. The first failure stops the run and throws.
   - **`GRACEFUL_ISOLATION`:** uses `Promise.allSettled`. A failed package is logged and the others finish.
5. In `GRACEFUL_ISOLATION` mode, the harness adds up token counts across all batches, records the slowest duration and writes a Markdown report to `parallel-test-results.md`.

The fifth sample package contains a sentinel that makes it fail on purpose. That shows what each mode does when one package fails.

## Repository Layout

```text
parallel-harness/
├── agents.json                    # Agent and concurrency settings
├── src/
│   ├── parallel-harness.ts        # The harness and its sample work packages
│   ├── smoke-runner.ts            # Smoke test runner
│   └── __tests__/                 # Tests with injected spokes and delay
├── parallel-test-results.md       # Sample telemetry report
├── .env.example
├── package.json
└── tsconfig.json
```

The harness accepts injected spoke runners, a file writer and a delay function, so the tests run without calling a model.

## Prerequisites

- Node.js and npm
- The sibling [llm-gateway](https://github.com/EnZa666/llm-gateway) package, declared as `"llm-gateway": "file:../llm-gateway"`
- Valid gateway credentials

Place the gateway repository next to this one:

```text
D:\GitHub\
├── parallel-harness\
└── llm-gateway\
```

## Setup

```powershell
npm install
```

Copy `.env.example` to `.env` and fill in your values. `.env` is ignored by Git.

```dotenv
API_KEY=your_gateway_api_key
BASE_URL=your_gateway_base_url
```

## Running

```powershell
npm start
```

```powershell
npm test
```

```powershell
npm run smoke
```

## When To Use This Pattern

Use it when the work packages are independent and the provider limits how fast you can call it. Pick `STRICT_HALT` when a partial result is worse than none, and `GRACEFUL_ISOLATION` when you can use whatever finishes and report the rest.
