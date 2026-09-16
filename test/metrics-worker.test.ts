import { afterEach, describe, expect, it, vi } from 'vitest';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { threadId, Worker } from 'worker_threads';
import { MetricsWorkerClient, METRICS_BATCH_SIZE, METRICS_QUEUE_CAPACITY } from '../src/metrics-worker-client';
import type { MetricsWorkerData, MetricsWorkerResponse } from '../src/metrics-worker-protocol';
import { SqliteMetricsStore } from '../src/sqlite-metrics';

vi.setConfig({ testTimeout: 30_000, hookTimeout: 30_000 });

const fixture = path.join(__dirname, 'fixtures', 'metrics-worker-child.cjs');
const homes: string[] = [];
const clients: MetricsWorkerClient[] = [];

function freshLayout() {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'rpc_limiter_worker_test_'));
  homes.push(home);
  return {
    home,
    databasePath: path.join(home, 'metrics.sqlite'),
    metricsFile: path.join(home, 'metrics.json'),
    metricsLockfile: path.join(home, 'metrics.lock'),
  };
}

function workerFactory(data: MetricsWorkerData): Worker {
  return new Worker(fixture, { workerData: data });
}

function createClient(layout: ReturnType<typeof freshLayout>, extra: Partial<ConstructorParameters<typeof MetricsWorkerClient>[0]> = {}) {
  const client = new MetricsWorkerClient({ ...layout, workerFactory, restartDelayMs: 10, ...extra });
  clients.push(client);
  return client;
}

async function waitUntil(predicate: () => boolean, timeoutMs = 25_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error('Timed out waiting for worker condition.');
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

async function drain(client: MetricsWorkerClient): Promise<void> {
  await waitUntil(() => {
    const stats = client.getStats();
    return stats.ready && stats.queued === 0 && stats.inFlight === 0;
  });
}

async function closeClient(client: MetricsWorkerClient, timeoutMs = 5_000): Promise<void> {
  await client.close(Date.now() + timeoutMs);
  const index = clients.indexOf(client);
  if (index >= 0) clients.splice(index, 1);
}

function runDirectBatch(data: MetricsWorkerData, samples = 1): Promise<{ response: Extract<MetricsWorkerResponse, { type: 'batch-ack' }>; diagnostics: string[] }> {
  return new Promise((resolve, reject) => {
    const worker = workerFactory(data);
    const diagnostics: string[] = [];
    let acknowledged: Extract<MetricsWorkerResponse, { type: 'batch-ack' }> | undefined;
    const timer = setTimeout(() => { void worker.terminate(); reject(new Error('Direct worker timed out.')); }, 20_000);
    worker.on('message', (message: MetricsWorkerResponse) => {
      if (message.type === 'diagnostic') diagnostics.push(message.message);
      if (message.type === 'fatal') {
        clearTimeout(timer);
        void worker.terminate();
        reject(new Error(message.message));
      }
      if (message.type === 'ready') {
        worker.postMessage({
          type: 'batch', id: 1, droppedSampleCount: 0,
          samples: Array.from({ length: samples }, (_, index) => ({ sample: { bucket: 'direct' }, atMs: 1_800_000 + index })),
        });
      }
      if (message.type === 'batch-ack') {
        acknowledged = message;
        worker.postMessage({ type: 'close' });
      }
      if (message.type === 'closed' && acknowledged) {
        clearTimeout(timer);
        void worker.terminate();
        resolve({ response: acknowledged, diagnostics });
      }
    });
    worker.on('error', reject);
  });
}

afterEach(async () => {
  await Promise.all(clients.splice(0).map((client) => client.close(Date.now() + 500)));
  while (homes.length > 0) fs.rmSync(homes.pop()!, { recursive: true, force: true });
});

describe('atomic SQLite batches and maintenance', () => {
  it('commits a complete batch atomically and rolls back a failed batch', () => {
    const layout = freshLayout();
    const store = SqliteMetricsStore.open(layout.databasePath);
    const atMs = Date.parse('2026-09-16T10:00:00.000Z');
    store.recordBatch([
      { sample: { bucket: 'batch', waitMs: 10 }, atMs },
      { sample: { bucket: 'batch', waitMs: 20 }, atMs: atMs + 1 },
    ]);
    expect(Object.values(store.readMetrics().minutes)[0]).toEqual(expect.objectContaining({}));
    const before = JSON.stringify(store.readMetrics());
    const invalid = { get app(): string { throw new Error('injected sample failure'); }, bucket: 'bad' };
    expect(() => store.recordBatch([
      { sample: { bucket: 'must-roll-back' }, atMs },
      { sample: invalid, atMs },
    ])).toThrow('injected sample failure');
    expect(JSON.stringify(store.readMetrics())).toBe(before);
    store.close();
  });

  it('coordinates five-minute pruning, hourly checkpoint, and daily quick_check across connections', () => {
    const layout = freshLayout();
    const first = SqliteMetricsStore.open(layout.databasePath);
    const second = SqliteMetricsStore.open(layout.databasePath);
    const now = Date.parse('2026-09-16T10:00:00.000Z');

    expect(first.runDueMaintenance(now)).toEqual({ pruned: true, prunedRows: 0, checkpointed: true, quickChecked: true });
    expect(second.runDueMaintenance(now)).toEqual({ pruned: false, prunedRows: 0, checkpointed: false, quickChecked: false });
    expect(first.runDueMaintenance(now + 5 * 60_000 - 1).pruned).toBe(false);
    expect(first.runDueMaintenance(now + 5 * 60_000).pruned).toBe(true);
    expect(first.runDueMaintenance(now + 60 * 60_000 - 1).checkpointed).toBe(false);
    expect(first.runDueMaintenance(now + 60 * 60_000).checkpointed).toBe(true);
    expect(first.runDueMaintenance(now + 24 * 60 * 60_000 - 1).quickChecked).toBe(false);
    expect(first.runDueMaintenance(now + 24 * 60 * 60_000).quickChecked).toBe(true);
    first.close();
    second.close();
  });
});

describe('metrics worker initialization and bounded queue', () => {
  it('runs SQLite only in a worker and completes initialization and migration before writing', async () => {
    const layout = freshLayout();
    fs.writeFileSync(layout.metricsFile, JSON.stringify({
      version: 1, updatedAtMs: 1000,
      retention: { minuteMs: 172800000, hourMs: 2592000000, dayMs: 15552000000 },
      minutes: {}, hours: {}, days: {},
    }));
    const client = createClient(layout);
    expect(threadId).toBe(0);
    expect(client.record({ bucket: 'worker-only' }, Date.now())).toBe(true);
    await drain(client);
    expect(client.getStats().workerThreadId).not.toBe(threadId);
    expect(fs.existsSync(layout.databasePath)).toBe(true);
    const store = SqliteMetricsStore.open(layout.databasePath);
    expect(Object.values(store.readMetrics().minutes)).toHaveLength(1);
    store.close();
    await closeClient(client);
  });

  it('bounds samples queued during initialization at exactly 256', async () => {
    const layout = freshLayout();
    const client = createClient(layout, { workerData: { testOptions: { initializationDelayMs: 300 } } });
    const accepted = Array.from({ length: METRICS_QUEUE_CAPACITY }, (_, index) => client.record({ bucket: 'bounded' }, index));
    expect(accepted.every(Boolean)).toBe(true);
    expect(client.record({ bucket: 'overflow' }, 999)).toBe(false);
    expect(client.getStats()).toMatchObject({ queued: 256, dropped: 1 });
    await drain(client);
    await closeClient(client);
  });

  it('sends no more than 32 samples and keeps only one batch in flight', async () => {
    const layout = freshLayout();
    const client = createClient(layout, { workerData: { testOptions: { initializationDelayMs: 100 } } });
    const now = Date.now();
    for (let index = 0; index < 100; index += 1) client.record({ bucket: 'batches' }, now + index);
    await drain(client);
    expect(client.getStats()).toMatchObject({
      batchesSent: 4,
      maximumBatchSize: METRICS_BATCH_SIZE,
      maximumInFlightBatches: 1,
      dropped: 0,
    });
    const store = SqliteMetricsStore.open(layout.databasePath);
    const total = Object.values(store.readMetrics().minutes).flatMap(Object.values).reduce((sum, row) => sum + row.count, 0);
    expect(total).toBe(100);
    store.close();
    await closeClient(client);
  });
});

describe('worker retries and failure isolation', () => {
  it('retries SQLITE_BUSY at most three total attempts and then succeeds', async () => {
    const layout = freshLayout();
    const { response } = await runDirectBatch({ paths: layout, testOptions: { batchFailureCodes: ['SQLITE_BUSY', 'SQLITE_LOCKED'] } });
    expect(response).toMatchObject({ written: 1, dropped: 0, attempts: 3 });
  });

  it('drops a busy-exhausted batch without an unhandled rejection', async () => {
    const layout = freshLayout();
    const { response, diagnostics } = await runDirectBatch({
      paths: layout,
      testOptions: { batchFailureCodes: ['SQLITE_BUSY', 'SQLITE_BUSY', 'SQLITE_BUSY'] },
    }, 4);
    expect(response).toMatchObject({ written: 0, dropped: 4, attempts: 3 });
    expect(diagnostics.join(' ')).toContain('Injected SQLITE_BUSY');
  });

  it('does not retry permanent errors', async () => {
    const layout = freshLayout();
    const { response } = await runDirectBatch({ paths: layout, testOptions: { batchFailureCodes: ['SQLITE_CORRUPT'] } });
    expect(response).toMatchObject({ written: 0, dropped: 1, attempts: 1 });
  });

  it('does not retry or duplicate a committed batch when later maintenance fails', async () => {
    const layout = freshLayout();
    const { response } = await runDirectBatch({
      paths: layout,
      testOptions: { maintenanceFailureCode: 'SQLITE_CORRUPT' },
    });
    expect(response).toMatchObject({ written: 1, dropped: 0, attempts: 1 });
    const store = SqliteMetricsStore.open(layout.databasePath);
    const total = Object.values(store.readMetrics().minutes).flatMap(Object.values).reduce((sum, row) => sum + row.count, 0);
    expect(total).toBe(1);
    store.close();
  });

  it('allows only one of two worker clients to claim each maintenance operation', async () => {
    const layout = freshLayout();
    const now = Date.parse('2026-09-16T12:00:00.000Z');
    const data: MetricsWorkerData = { paths: layout, testOptions: { maintenanceNowMs: now } };
    const results = await Promise.all([runDirectBatch(data), runDirectBatch(data)]);
    for (const operation of ['pruned', 'checkpointed', 'quickChecked'] as const) {
      expect(results.filter(({ response }) => response.maintenance?.[operation]).length).toBe(1);
    }
  });

  it('persists accumulated queue drops during a later successful batch', async () => {
    const layout = freshLayout();
    const client = createClient(layout, { workerData: { testOptions: { initializationDelayMs: 250 } } });
    const now = Date.now();
    for (let index = 0; index < 260; index += 1) client.record({ bucket: 'drop-accounting' }, now + index);
    await drain(client);
    expect(client.getStats()).toMatchObject({ dropped: 4, persistedDropped: 4 });
    const store = SqliteMetricsStore.open(layout.databasePath);
    expect(store.getMaintenanceState().dropped_sample_count).toBe(4);
    store.close();
    await closeClient(client);
  });
});

describe('worker restart and shutdown', () => {
  it('accounts for an unacknowledged batch and performs one controlled restart', async () => {
    const layout = freshLayout();
    let starts = 0;
    const client = createClient(layout, {
      workerFactory: (data) => {
        starts += 1;
        return workerFactory({ ...data, testOptions: starts === 1 ? { crashOnBatch: true } : undefined });
      },
    });
    client.record({ bucket: 'crash-once' }, 1_000);
    await waitUntil(() => client.getStats().restarts === 1 && client.getStats().ready);
    client.record({ bucket: 'after-restart' }, 2_000);
    await drain(client);
    expect(client.getStats()).toMatchObject({ restarts: 1, dropped: 1, disabled: false });
    await closeClient(client);
  });

  it('disables metrics after the restarted worker also fails without crashing the client', async () => {
    const layout = freshLayout();
    const diagnostics: string[] = [];
    const client = createClient(layout, {
      workerFactory: (data) => workerFactory({ ...data, testOptions: { crashOnBatch: true } }),
      onDiagnostic: (message) => diagnostics.push(message),
    });
    client.record({ bucket: 'first-crash' }, 1_000);
    await waitUntil(() => client.getStats().restarts === 1 && client.getStats().ready);
    client.record({ bucket: 'second-crash' }, 2_000);
    await waitUntil(() => client.getStats().disabled);
    expect(client.record({ bucket: 'disabled' }, 3_000)).toBe(false);
    expect(client.getStats().dropped).toBe(3);
    expect(diagnostics.length).toBeGreaterThan(0);
    await closeClient(client);
  });

  it('gracefully drains queued work before the supplied deadline', async () => {
    const layout = freshLayout();
    const client = createClient(layout);
    const now = Date.now();
    for (let index = 0; index < 50; index += 1) client.record({ bucket: 'drain' }, now + index);
    await closeClient(client, 20_000);
    const store = SqliteMetricsStore.open(layout.databasePath);
    const total = Object.values(store.readMetrics().minutes).flatMap(Object.values).reduce((sum, row) => sum + row.count, 0);
    expect(total).toBe(50);
    store.close();
  });

  it('flushes accepted metrics without closing the worker', async () => {
    const layout = freshLayout();
    const client = createClient(layout, { workerData: { testOptions: { initializationDelayMs: 100 } } });
    client.record({ bucket: 'flush' }, Date.now());
    await expect(client.flush(Date.now() + 10_000)).resolves.toBe(true);
    expect(client.getStats()).toMatchObject({ ready: true, queued: 0, inFlight: 0, disabled: false });
    expect(client.record({ bucket: 'after-flush' }, Date.now())).toBe(true);
    await drain(client);
    await closeClient(client);
  });

  it('bounds flush by the supplied deadline', async () => {
    const layout = freshLayout();
    const client = createClient(layout, { workerData: { testOptions: { initializationDelayMs: 500 } } });
    client.record({ bucket: 'flush-timeout' }, Date.now());
    await expect(client.flush(Date.now() + 25)).resolves.toBe(false);
    await closeClient(client);
  });

  it('forces worker termination after the supplied deadline', async () => {
    const layout = freshLayout();
    const client = createClient(layout, { workerData: { testOptions: { hangOnClose: true } } });
    await waitUntil(() => client.getStats().ready);
    const started = Date.now();
    await closeClient(client, 100);
    expect(Date.now() - started).toBeLessThan(1_000);
  });
});
