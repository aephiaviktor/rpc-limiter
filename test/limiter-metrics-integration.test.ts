import { afterEach, describe, expect, it, vi } from 'vitest';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { Worker } from 'worker_threads';
import { RpcLimiter, resolvePaths } from '../src';
import type { MetricsWorkerData } from '../src/metrics-worker-protocol';
import { DEFAULT_METRICS_RETENTION } from '../src/metrics';
import { SqliteMetricsStore } from '../src/sqlite-metrics';

vi.setConfig({ testTimeout: 30_000, hookTimeout: 30_000 });

const workerFixture = path.join(__dirname, 'fixtures', 'metrics-worker-child.cjs');
const homes: string[] = [];
const limiters: RpcLimiter[] = [];

function freshHome(): string {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'rpc_limiter_integration_'));
  homes.push(home);
  return home;
}

function createWorker(data: MetricsWorkerData): Worker {
  return new Worker(workerFixture, { workerData: data });
}

function createLimiter(home: string, extra: ConstructorParameters<typeof RpcLimiter>[0] = {}): RpcLimiter {
  const limiter = new RpcLimiter({
    homeOverride: home,
    configOverride: { buckets: { 'rpc:shared': { intervalMs: 0 } } },
    metrics: { workerFactory: createWorker },
    ...extra,
  });
  limiters.push(limiter);
  return limiter;
}

async function waitUntil(predicate: () => boolean, timeoutMs = 20_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error('Timed out waiting for integration condition.');
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

function writeEmptyLegacyMetrics(file: string): Buffer {
  const contents = Buffer.from(JSON.stringify({
    version: 1,
    updatedAtMs: Date.parse('2026-09-16T08:00:00.000Z'),
    retention: DEFAULT_METRICS_RETENTION,
    minutes: {},
    hours: {},
    days: {},
  }, null, 2));
  fs.writeFileSync(file, contents);
  return contents;
}

function metricTotal(store: SqliteMetricsStore): number {
  return Object.values(store.readMetrics().minutes)
    .flatMap(Object.values)
    .reduce((sum, counter) => sum + counter.count + counter.rejectedCount, 0);
}

afterEach(async () => {
  await Promise.all(limiters.splice(0).map((limiter) => limiter.closeMetrics(Date.now() + 2_000)));
  while (homes.length > 0) fs.rmSync(homes.pop()!, { recursive: true, force: true });
});

describe('RpcLimiter SQLite metrics integration', () => {
  it('resolves the default SQLite path beside the legacy and state files', () => {
    const home = freshHome();
    expect(resolvePaths(home)).toMatchObject({
      databasePath: path.join(home, 'rpc-limiter.sqlite'),
      stateFile: path.join(home, 'state.json'),
      metricsFile: path.join(home, 'metrics.json'),
      lockfile: path.join(home, 'rpc.lock'),
      metricsLockfile: path.join(home, 'metrics.lock'),
    });
  });

  it('admits limiter calls while metrics initialization is still pending', async () => {
    const home = freshHome();
    const limiter = createLimiter(home, {
      metrics: { workerFactory: createWorker, workerData: { testOptions: { initializationDelayMs: 500 } } },
    });
    const started = Date.now();
    await expect(limiter.wait('rpc:shared', { metrics: { app: 'integration', method: 'getBalance' } }))
      .resolves.toEqual({ provider: 'main' });
    expect(Date.now() - started).toBeLessThan(300);
    expect(limiter.getMetricsHealth()).toMatchObject({ ready: false, queued: 1, disabled: false });
    await expect(limiter.flushMetrics(Date.now() + 10_000)).resolves.toBe(true);
  });

  it('migrates legacy JSON once and records subsequent samples only in SQLite', async () => {
    const home = freshHome();
    const paths = resolvePaths(home);
    const original = writeEmptyLegacyMetrics(paths.metricsFile);
    const limiter = createLimiter(home);

    await limiter.wait('rpc:shared', { metrics: { app: 'gm', profile: 'main', method: 'getBalance' } });
    await expect(limiter.flushMetrics(Date.now() + 10_000)).resolves.toBe(true);
    expect(fs.readFileSync(paths.metricsFile)).toEqual(original);
    expect(fs.readdirSync(home).filter((name) => name.startsWith('metrics.json.tmp.'))).toEqual([]);

    const store = SqliteMetricsStore.open(paths.databasePath);
    expect(metricTotal(store)).toBe(1);
    store.close();
    const stateAfterAdmission = fs.readFileSync(paths.stateFile);
    await new Promise((resolve) => setTimeout(resolve, 25));
    expect(fs.readFileSync(paths.stateFile)).toEqual(stateAfterAdmission);
  });

  it('isolates worker failure and queue saturation from limiter admission', async () => {
    const failedHome = freshHome();
    const failed = createLimiter(failedHome, {
      metrics: { workerFactory: createWorker, restartDelayMs: 1, workerData: { testOptions: { crashOnInitialize: true } } },
    });
    await expect(failed.wait('rpc:shared')).resolves.toEqual({ provider: 'main' });
    await waitUntil(() => failed.getMetricsHealth().disabled);

    const saturatedHome = freshHome();
    const saturated = createLimiter(saturatedHome, {
      metrics: { workerFactory: createWorker, workerData: { testOptions: { initializationDelayMs: 1_500 } } },
    });
    const accepted = 300;
    for (let index = 0; index < accepted; index += 1) {
      await expect(saturated.wait('rpc:shared', { label: `call-${index}` })).resolves.toEqual(expect.objectContaining({ provider: expect.any(String) }));
    }
    // Timing-independent saturation invariants: exactly capacity samples were
    // accepted and the excess was dropped at enqueue time; the bounded queue
    // never held more than 256 outstanding samples at once.
    const health = saturated.getMetricsHealth();
    expect(health.queued + health.inFlight).toBeLessThanOrEqual(256);
    expect(health.dropped).toBe(accepted - 256);
    await expect(saturated.flushMetrics(Date.now() + 20_000)).resolves.toBe(true);
    expect(saturated.getMetricsHealth()).toMatchObject({ dropped: accepted - 256, disabled: false });
  });

  it('reuses one worker for multiple limiter instances sharing a database', async () => {
    const home = freshHome();
    let workerCount = 0;
    const factory = (data: MetricsWorkerData): Worker => {
      workerCount += 1;
      return createWorker(data);
    };
    const first = createLimiter(home, { metrics: { workerFactory: factory } });
    const second = createLimiter(home, { metrics: { workerFactory: factory } });
    expect(workerCount).toBe(1);
    expect(first.getMetricsHealth().sharedUsers).toBe(2);
    expect(second.getMetricsHealth().sharedUsers).toBe(2);

    await first.wait('rpc:shared');
    await second.wait('rpc:shared');
    await expect(second.flushMetrics(Date.now() + 10_000)).resolves.toBe(true);
    await first.closeMetrics(Date.now() + 2_000);
    expect(second.getMetricsHealth()).toMatchObject({ sharedUsers: 1, closed: false });
    await second.closeMetrics(Date.now() + 5_000);
  });

  it('reports health and supports bounded flush and close', async () => {
    const home = freshHome();
    const limiter = createLimiter(home);
    await limiter.wait('rpc:shared');
    expect(limiter.getMetricsHealth()).toEqual(expect.objectContaining({
      ready: expect.any(Boolean), queued: expect.any(Number), inFlight: expect.any(Number),
      dropped: expect.any(Number), disabled: false, sharedUsers: 1, closed: false,
    }));
    await expect(limiter.flushMetrics(Date.now() + 10_000)).resolves.toBe(true);
    await expect(limiter.closeMetrics(Date.now() + 5_000)).resolves.toBeUndefined();
    expect(limiter.getMetricsHealth()).toMatchObject({ sharedUsers: 0, closed: true });
  });
});
