/**
 * Fuzz testing configuration.
 */

export const FUZZ_CONFIG = {
  // Number of test runs per property (default)
  numRuns: process.env.FUZZ_RUNS ? parseInt(process.env.FUZZ_RUNS, 10) : 100,

  // CI mode runs fewer iterations for faster feedback
  ciNumRuns: 25,

  // Timeout per test case in milliseconds
  timeout: 5000,

  // Enable verbose output for debugging
  verbose: process.env.FUZZ_VERBOSE === 'true',
};

type Env = Record<string, string | undefined>;

/**
 * The seed for this process: `FUZZ_SEED` when set (to replay a failure), otherwise a random
 * 32-bit integer. Pure so a test can pin it down; `getFuzzSeed` is the cached, logging use.
 */
export function resolveFuzzSeed(env: Env, random: () => number = Math.random): number {
  const raw = env.FUZZ_SEED;
  if (raw === undefined || raw === '') {
    return Math.floor(random() * 0x100000000) | 0;
  }
  if (!/^-?\d+$/.test(raw)) {
    throw new Error(`FUZZ_SEED must be an integer, got "${raw}"`);
  }
  return parseInt(raw, 10);
}

let processSeed: number | undefined;

/**
 * One seed per process, printed once, given to every `fc.assert`, so a failing CI run can be
 * replayed with `FUZZ_SEED=<n> npm run test:fuzz`.
 */
export function getFuzzSeed(): number {
  if (processSeed === undefined) {
    processSeed = resolveFuzzSeed(process.env);
    console.log(`fuzz seed: ${processSeed} (replay: FUZZ_SEED=${processSeed})`);
  }
  return processSeed;
}

export type DualTargetPolicy =
  | { mode: 'run' }
  | { mode: 'skip'; reason: string }
  | { mode: 'fail'; reason: string };

/**
 * What the dual-target (MangoDB vs MongoDB) tests do:
 *  - with MONGODB_URI: run;
 *  - without it: skip, reported as skipped, never as passed;
 *  - without it under CI=true: fail, unless FUZZ_ALLOW_SKIP=true. That opt-out is set on the
 *    jobs that have no MongoDB by design (test-mangodb, test-bson7, release.yml); any other job
 *    that loses its URI goes red instead of quietly comparing nothing.
 */
export function dualTargetPolicy(env: Env): DualTargetPolicy {
  if (env.MONGODB_URI) return { mode: 'run' };
  const reason = 'MONGODB_URI is not set, so nothing is compared with MongoDB';
  if (env.CI === 'true' && env.FUZZ_ALLOW_SKIP !== 'true') {
    return { mode: 'fail', reason: `${reason} (CI=true; set FUZZ_ALLOW_SKIP=true to allow it)` };
  }
  return { mode: 'skip', reason };
}

/**
 * Options for `it(name, dualTargetTestOptions(), fn)` on each dual-target test: a skip
 * with the reason when they cannot compare. Under the 'fail' policy the suite runs and
 * `runDualTargetFuzz` throws, so the failure is the test's own.
 */
export function dualTargetTestOptions(env: Env = process.env): { skip?: string } {
  const policy = dualTargetPolicy(env);
  return policy.mode === 'skip' ? { skip: policy.reason } : {};
}

/**
 * Check if running in CI environment.
 */
export function isCIMode(): boolean {
  return process.env.CI === 'true';
}

/**
 * Get the number of runs to use based on environment.
 */
export function getNumRuns(): number {
  return isCIMode() ? FUZZ_CONFIG.ciNumRuns : FUZZ_CONFIG.numRuns;
}
