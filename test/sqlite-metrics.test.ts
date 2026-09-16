import { afterEach, describe, expect, it } from 'vitest';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { recordRpcMetric, readMetrics, resolvePaths, RpcMetricSample, RpcMetricsState } from '../src';

const { DatabaseSync } = process.getBuiltinModule('node:sqlite') as typeof import('node:sqlite');
import {
  MINIMUM_SQLITE_VERSION,
  SQLITE_METRICS_SCHEMA_VERSION,
  SqliteMetricsStore,
  verifySqliteRuntimeVersion,
} from '../src/sqlite-metrics';

const homes: string[] = [];

function freshDatabase(): { home: string; databasePath: string } {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'rpc_limiter_sqlite_metrics_test_'));
  homes.push(home);
  return { home, databasePath: path.join(home, 'metrics.sqlite') };
}

function flattenMetrics(metrics: RpcMetricsState): Record<string, unknown>[] {
  return (['minutes', 'hours', 'days'] as const).flatMap((scope) =>
    Object.entries(metrics[scope]).flatMap(([window, counters]) =>
      Object.values(counters).map((counter) => ({ scope, window, ...counter })),
    ),
  ).sort((left, right) => JSON.stringify(left).localeCompare(JSON.stringify(right)));
}

function counterAt(metrics: RpcMetricsState, scope: 'minutes' | 'hours' | 'days', index = 0) {
  const counters = Object.values(metrics[scope]).flatMap((window) => Object.values(window));
  return counters[index];
}

afterEach(() => {
  while (homes.length > 0) {
    fs.rmSync(homes.pop()!, { recursive: true, force: true });
  }
});

describe('SQLite metrics runtime validation', () => {
  it('accepts the minimum SQLite version and newer versions', () => {
    expect(verifySqliteRuntimeVersion(MINIMUM_SQLITE_VERSION)).toBe(MINIMUM_SQLITE_VERSION);
    expect(verifySqliteRuntimeVersion('3.53.1')).toBe('3.53.1');
  });

  it('rejects older and malformed SQLite versions', () => {
    expect(() => verifySqliteRuntimeVersion('3.51.2')).toThrow(/3\.51\.3 or newer/);
    expect(() => verifySqliteRuntimeVersion('not-a-version')).toThrow(/invalid SQLite version/i);
  });
});

describe('SqliteMetricsStore schema and configuration', () => {
  it('creates the complete schema and initializes it idempotently', () => {
    const { databasePath } = freshDatabase();
    const first = SqliteMetricsStore.open(databasePath);
    first.close();
    const second = SqliteMetricsStore.open(databasePath);

    const tables = second.listTables();
    expect(tables).toEqual([
      'legacy_metrics_migration',
      'maintenance_state',
      'metric_windows',
      'metrics_state',
      'schema_migrations',
    ]);
    expect(second.getSchemaVersion()).toBe(SQLITE_METRICS_SCHEMA_VERSION);
    second.close();
  });

  it('rejects a newer schema version', () => {
    const { databasePath } = freshDatabase();
    const database = new DatabaseSync(databasePath);
    database.exec('PRAGMA user_version = 99');
    database.close();

    expect(() => SqliteMetricsStore.open(databasePath)).toThrow(/unsupported SQLite metrics schema version 99/i);
  });

  it('rejects an unknown non-empty schema without version metadata', () => {
    const { databasePath } = freshDatabase();
    const database = new DatabaseSync(databasePath);
    database.exec('CREATE TABLE unknown_table (value TEXT)');
    database.close();

    expect(() => SqliteMetricsStore.open(databasePath)).toThrow(/schema version 0: database is not empty/i);
  });

  it('enables WAL and all required connection PRAGMAs', () => {
    const { databasePath } = freshDatabase();
    const store = SqliteMetricsStore.open(databasePath);

    expect(store.getPragmas()).toEqual({
      journalMode: 'wal',
      foreignKeys: 1,
      synchronous: 1,
      busyTimeout: 25,
      walAutocheckpoint: 256,
      journalSizeLimit: 8_388_608,
    });
    store.close();
  });

  it('returns ok from the database integrity check', () => {
    const { databasePath } = freshDatabase();
    const store = SqliteMetricsStore.open(databasePath);
    expect(store.integrityCheck()).toBe('ok');
    store.close();
  });
});

describe('SqliteMetricsStore recording', () => {
  it('records one sample into minute, hour, and day windows', () => {
    const { databasePath } = freshDatabase();
    const store = SqliteMetricsStore.open(databasePath);
    const now = Date.parse('2026-09-16T08:34:56.789Z');

    store.record({ app: 'GM', profile: 'one', bucket: 'rpc:shared', method: 'getAccountInfo', provider: 'main' }, now);
    const metrics = store.readMetrics();

    expect(Object.keys(metrics.minutes)).toEqual(['2026-09-16T08:34']);
    expect(Object.keys(metrics.hours)).toEqual(['2026-09-16T08']);
    expect(Object.keys(metrics.days)).toEqual(['2026-09-16']);
    expect(counterAt(metrics, 'minutes')).toMatchObject({ count: 1, rejectedCount: 0, lastAtMs: now });
    store.close();
  });

  it('aggregates repeated samples with exact wait, maximum, and latest-time semantics', () => {
    const { databasePath } = freshDatabase();
    const store = SqliteMetricsStore.open(databasePath);
    const firstAt = Date.parse('2026-09-16T08:34:10.000Z');
    const latestAt = firstAt + 20_000;
    const earlierAt = firstAt + 5_000;
    const sample = { app: 'GM', profile: 'one', bucket: 'rpc:shared', method: 'getBalance', provider: 'fallback' as const };

    store.record({ ...sample, waitMs: 25.4 }, firstAt);
    store.record({ ...sample, waitMs: 90.6 }, latestAt);
    store.record({ ...sample, waitMs: 10 }, earlierAt);

    expect(counterAt(store.readMetrics(), 'minutes')).toMatchObject({
      count: 3,
      waitedCount: 3,
      totalWaitMs: 126,
      maxWaitMs: 91,
      rejectedCount: 0,
      lastAtMs: latestAt,
    });
    store.close();
  });

  it('matches JSON rejected-sample behavior without incrementing count', () => {
    const { databasePath } = freshDatabase();
    const store = SqliteMetricsStore.open(databasePath);
    const now = Date.parse('2026-09-16T08:34:56.789Z');

    store.record({ bucket: 'rpc:shared', rejected: true, waitMs: 12 }, now);

    expect(counterAt(store.readMetrics(), 'minutes')).toMatchObject({
      app: 'unknown-app',
      profile: 'default',
      method: 'UNKNOWN',
      provider: 'main',
      count: 0,
      rejectedCount: 1,
      waitedCount: 1,
      totalWaitMs: 12,
      maxWaitMs: 12,
    });
    store.close();
  });

  it('keeps every label dimension and provider separate', () => {
    const { databasePath } = freshDatabase();
    const store = SqliteMetricsStore.open(databasePath);
    const now = Date.parse('2026-09-16T08:34:56.789Z');
    const samples: RpcMetricSample[] = [
      { app: 'GM', profile: 'a', bucket: 'one', method: 'getBalance', provider: 'main' },
      { app: 'LM', profile: 'a', bucket: 'one', method: 'getBalance', provider: 'main' },
      { app: 'GM', profile: 'b', bucket: 'one', method: 'getBalance', provider: 'main' },
      { app: 'GM', profile: 'a', bucket: 'two', method: 'getBalance', provider: 'main' },
      { app: 'GM', profile: 'a', bucket: 'one', method: 'getSlot', provider: 'main' },
      { app: 'GM', profile: 'a', bucket: 'one', method: 'getBalance', provider: 'fallback' },
    ];

    samples.forEach((sample) => store.record(sample, now));
    const counters = Object.values(store.readMetrics().minutes).flatMap((window) => Object.values(window));

    expect(counters).toHaveLength(samples.length);
    expect(counters.every((counter) => counter.count === 1)).toBe(true);
    store.close();
  });
});

describe('SqliteMetricsStore retention and persistence', () => {
  it('retains exact boundaries and prunes only expired rows for every window type', () => {
    const { databasePath } = freshDatabase();
    const store = SqliteMetricsStore.open(databasePath);
    const now = Date.parse('2026-09-16T12:34:56.000Z');

    store.close();
    const database = new DatabaseSync(databasePath);
    const insert = database.prepare(`
      INSERT INTO metric_windows (
        window_type, window_start_ms, app, profile, bucket, method, provider,
        count, waited_count, total_wait_ms, max_wait_ms, rejected_count, last_event_ms
      ) VALUES (?, ?, 'test', 'default', ?, 'GET_BALANCE', 'main', 1, 0, 0, 0, 0, ?)
    `);
    const boundaries = [
      ['minute', 48 * 60 * 60 * 1000, 'minute'],
      ['hour', 30 * 24 * 60 * 60 * 1000, 'hour'],
      ['day', 180 * 24 * 60 * 60 * 1000, 'day'],
    ] as const;
    for (const [windowType, retentionMs, label] of boundaries) {
      insert.run(windowType, now - retentionMs, `retained-${label}`, now);
      insert.run(windowType, now - retentionMs - 1, `expired-${label}`, now);
    }
    database.close();
    store.reopen();

    expect(store.prune(now)).toBe(3);
    expect(flattenMetrics(store.readMetrics()).map((row) => row.bucket).sort()).toEqual([
      'retained-day',
      'retained-hour',
      'retained-minute',
    ]);
    store.close();
  });

  it('does not run retention maintenance during ordinary recording', () => {
    const { databasePath } = freshDatabase();
    const store = SqliteMetricsStore.open(databasePath);
    const now = Date.parse('2026-09-16T12:00:00.000Z');
    store.close();

    const database = new DatabaseSync(databasePath);
    database.prepare(`
      INSERT INTO metric_windows (
        window_type, window_start_ms, app, profile, bucket, method, provider,
        count, waited_count, total_wait_ms, max_wait_ms, rejected_count, last_event_ms
      ) VALUES ('minute', ?, 'test', 'default', 'expired-but-unpruned', 'GET_BALANCE', 'main', 1, 0, 0, 0, 0, ?)
    `).run(now - 49 * 60 * 60 * 1000, now);
    database.close();

    store.reopen();
    store.record({ bucket: 'current', method: 'getBalance' }, now);
    expect(flattenMetrics(store.readMetrics()).map((row) => row.bucket)).toContain('expired-but-unpruned');
    store.close();
  });

  it('closes, reopens, and preserves recorded values', () => {
    const { databasePath } = freshDatabase();
    const now = Date.parse('2026-09-16T08:34:56.789Z');
    const store = SqliteMetricsStore.open(databasePath);
    store.record({ app: 'GM', bucket: 'rpc:shared', method: 'getBalance', waitMs: 45 }, now);
    store.close();

    store.reopen();
    expect(counterAt(store.readMetrics(), 'days')).toMatchObject({ count: 1, totalWaitMs: 45, lastAtMs: now });
    store.close();
  });
});

describe('SQLite and JSON metrics equivalence', () => {
  it('produces identical counters for deterministic synthetic samples', async () => {
    const { home, databasePath } = freshDatabase();
    const jsonPaths = resolvePaths(path.join(home, 'json'));
    const store = SqliteMetricsStore.open(databasePath);
    const start = Date.parse('2026-09-15T23:59:10.000Z');
    const samples: Array<{ sample: RpcMetricSample; at: number }> = [
      { sample: { app: 'GM', profile: 'alpha', bucket: 'rpc:shared', method: 'Connection.getAccountInfo()', provider: 'main' }, at: start },
      { sample: { app: 'GM', profile: 'alpha', bucket: 'rpc:shared', method: 'getAccountInfo', provider: 'main', waitMs: 10.4 }, at: start + 55_000 },
      { sample: { app: 'GM', profile: 'alpha', bucket: 'rpc:shared', method: 'getAccountInfo', provider: 'main', rejected: true, waitMs: 7.6 }, at: start + 60_000 },
      { sample: { app: 'LM', profile: 'beta', bucket: 'rpc:priority', method: 'sendRawTransaction', provider: 'fallback', waitMs: 101 }, at: start + 3_700_000 },
      { sample: { app: '  ', profile: '', bucket: '', method: undefined, provider: undefined, waitMs: -2 }, at: start + 86_400_000 },
    ];

    for (const { sample, at } of samples) {
      await recordRpcMetric(jsonPaths, sample, at);
      store.record(sample, at);
    }

    const jsonMetrics = readMetrics(jsonPaths.metricsFile, samples.at(-1)!.at);
    expect(flattenMetrics(store.readMetrics())).toEqual(flattenMetrics(jsonMetrics));
    store.close();
  });
});
