import { afterEach, describe, expect, it } from 'vitest';
import * as crypto from 'crypto';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { spawn } from 'child_process';
import { DEFAULT_METRICS_RETENTION, RpcMetricCounter, RpcMetricsState } from '../src/metrics';
import { SqliteMetricsStore } from '../src/sqlite-metrics';
import { exportLegacyMetrics, importLegacyMetrics } from '../src/sqlite-migration';

const { DatabaseSync } = process.getBuiltinModule('node:sqlite') as typeof import('node:sqlite');
const electron = '/home/viktor/.openclaw/workspace-neo/github/lm-market-bot/node_modules/electron/dist/electron';
const homes: string[] = [];

function freshLayout() {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'rpc_limiter_sqlite_migration_test_'));
  homes.push(home);
  return {
    home,
    databasePath: path.join(home, 'metrics.sqlite'),
    metricsFile: path.join(home, 'metrics.json'),
    metricsLockfile: path.join(home, 'metrics.lock'),
  };
}

function metricKey(counter: RpcMetricCounter): string {
  return [counter.app, counter.profile, counter.bucket, counter.method, counter.provider]
    .map(encodeURIComponent)
    .join('|');
}

function createLegacyMetrics(): RpcMetricsState {
  const minute: RpcMetricCounter = {
    app: 'GM Market Bot', profile: 'alpha', bucket: 'rpc:shared', method: 'GET_ACCOUNT_INFO', provider: 'main',
    count: 7, waitedCount: 2, totalWaitMs: 35, maxWaitMs: 25, rejectedCount: 1,
    lastAtMs: Date.parse('2026-09-16T08:34:59.500Z'),
  };
  const hour: RpcMetricCounter = {
    app: 'LM Market Bot', profile: 'beta', bucket: 'rpc:priority', method: 'SEND_TRANSACTION', provider: 'fallback',
    count: 4, waitedCount: 1, totalWaitMs: 101, maxWaitMs: 101, rejectedCount: 2,
    lastAtMs: Date.parse('2026-09-16T08:59:01.000Z'),
  };
  const day: RpcMetricCounter = {
    app: 'GM Market Bot', profile: 'default', bucket: 'rpc:shared', method: 'GET_BALANCE', provider: 'main',
    count: 19, waitedCount: 3, totalWaitMs: 120, maxWaitMs: 60, rejectedCount: 0,
    lastAtMs: Date.parse('2026-09-16T20:00:00.000Z'),
  };
  return {
    version: 1,
    updatedAtMs: Date.parse('2026-09-16T20:00:00.000Z'),
    retention: { ...DEFAULT_METRICS_RETENTION },
    minutes: { '2026-09-16T08:34': { [metricKey(minute)]: minute } },
    hours: { '2026-09-16T08': { [metricKey(hour)]: hour } },
    days: { '2026-09-16': { [metricKey(day)]: day } },
  };
}

function writeLegacy(file: string, metrics: unknown = createLegacyMetrics()): Buffer {
  const contents = Buffer.from(JSON.stringify(metrics, null, 2));
  fs.writeFileSync(file, contents);
  return contents;
}

function sha256(contents: Buffer): string {
  return crypto.createHash('sha256').update(contents).digest('hex');
}

function migrationRow(databasePath: string): Record<string, unknown> | undefined {
  const database = new DatabaseSync(databasePath);
  const row = database.prepare('SELECT * FROM legacy_metrics_migration WHERE migration_name = ?')
    .get('legacy-metrics-json-v1') as Record<string, unknown> | undefined;
  database.close();
  return row;
}

function metricRowCount(databasePath: string): number {
  const database = new DatabaseSync(databasePath);
  const row = database.prepare('SELECT COUNT(*) AS count FROM metric_windows').get() as { count: number };
  database.close();
  return row.count;
}

function runImportChild(layout: ReturnType<typeof freshLayout>): Promise<Record<string, unknown>> {
  return new Promise((resolve, reject) => {
    const child = spawn(electron, [path.join(__dirname, 'fixtures', 'sqlite-migration-child.cjs'), layout.databasePath, layout.metricsFile, layout.metricsLockfile], {
      cwd: path.join(__dirname, '..'),
      env: { ...process.env, ELECTRON_RUN_AS_NODE: '1' },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    child.stdout.setEncoding('utf8').on('data', (chunk) => { stdout += chunk; });
    child.stderr.setEncoding('utf8').on('data', (chunk) => { stderr += chunk; });
    child.on('error', reject);
    child.on('exit', (code) => {
      if (code !== 0) return reject(new Error(`migration child exited ${code}: ${stderr}`));
      resolve(JSON.parse(stdout.trim()) as Record<string, unknown>);
    });
  });
}

afterEach(() => {
  while (homes.length > 0) fs.rmSync(homes.pop()!, { recursive: true, force: true });
});

describe('legacy metrics migration', () => {
  it('imports valid JSON exactly, preserves the source, and verifies its timestamped backup', async () => {
    const layout = freshLayout();
    const source = writeLegacy(layout.metricsFile);
    const result = await importLegacyMetrics({ ...layout, nowMs: () => Date.parse('2026-09-16T09:10:11.000Z') });

    expect(result.status).toBe('complete');
    expect(result.importedRowCount).toBe(3);
    expect(result.backupPath).toMatch(/metrics\.json\.pre-sqlite-20260916-091011\.bak$/);
    expect(fs.readFileSync(layout.metricsFile)).toEqual(source);
    const backup = fs.readFileSync(result.backupPath!);
    expect(backup).toEqual(source);
    expect(sha256(backup)).toBe(sha256(source));

    const store = SqliteMetricsStore.open(layout.databasePath);
    expect(store.readMetrics()).toEqual(createLegacyMetrics());
    store.close();
    expect(migrationRow(layout.databasePath)).toMatchObject({
      status: 'complete',
      imported_row_count: 3,
      source_size_bytes: source.length,
      source_sha256: sha256(source),
      backup_path: result.backupPath,
      source_count: 30,
      imported_count: 30,
      source_waited_count: 6,
      imported_waited_count: 6,
      source_total_wait_ms: 256,
      imported_total_wait_ms: 256,
      source_rejected_count: 3,
      imported_rejected_count: 3,
    });
    expect(migrationRow(layout.databasePath)?.source_rows_sha256)
      .toBe(migrationRow(layout.databasePath)?.imported_rows_sha256);
  });

  it('is idempotent and does not duplicate counters or backups', async () => {
    const layout = freshLayout();
    writeLegacy(layout.metricsFile);
    const options = { ...layout, nowMs: () => Date.parse('2026-09-16T09:10:11.000Z') };

    expect((await importLegacyMetrics(options)).status).toBe('complete');
    expect((await importLegacyMetrics(options)).status).toBe('already_complete');
    expect(metricRowCount(layout.databasePath)).toBe(3);
    expect(fs.readdirSync(layout.home).filter((name) => name.includes('.pre-sqlite-'))).toHaveLength(1);
  });

  it('rejects invalid JSON, rolls back, and records a bounded failure', async () => {
    const layout = freshLayout();
    fs.writeFileSync(layout.metricsFile, '{broken');

    await expect(importLegacyMetrics(layout)).rejects.toThrow(/invalid legacy metrics JSON/i);
    expect(metricRowCount(layout.databasePath)).toBe(0);
    expect(migrationRow(layout.databasePath)).toMatchObject({ status: 'failed' });
    expect(String(migrationRow(layout.databasePath)?.last_error_message).length).toBeLessThanOrEqual(500);
  });

  it.each([
    ['invalid structure', { version: 1 }],
    ['invalid numeric value', (() => { const value = createLegacyMetrics(); Object.values(value.minutes)[0][Object.keys(Object.values(value.minutes)[0])[0]].count = -1; return value; })()],
  ])('rejects %s', async (_name, invalid) => {
    const layout = freshLayout();
    writeLegacy(layout.metricsFile, invalid);

    await expect(importLegacyMetrics(layout)).rejects.toThrow(/legacy metrics/i);
    expect(metricRowCount(layout.databasePath)).toBe(0);
    expect(migrationRow(layout.databasePath)).toMatchObject({ status: 'failed' });
  });

  it('records complete_no_source only for a genuinely new database', async () => {
    const layout = freshLayout();
    const result = await importLegacyMetrics(layout);
    expect(result.status).toBe('complete_no_source');
    expect(migrationRow(layout.databasePath)).toMatchObject({ status: 'complete_no_source' });
  });

  it('treats a missing source after a recorded attempt as failure', async () => {
    const layout = freshLayout();
    fs.writeFileSync(layout.metricsFile, '{broken');
    await expect(importLegacyMetrics(layout)).rejects.toThrow();
    fs.unlinkSync(layout.metricsFile);

    await expect(importLegacyMetrics(layout)).rejects.toThrow(/unexpectedly missing/i);
    expect(migrationRow(layout.databasePath)).toMatchObject({ status: 'failed' });
  });

  it('rolls back an injected import failure and succeeds on retry', async () => {
    const layout = freshLayout();
    writeLegacy(layout.metricsFile);

    await expect(importLegacyMetrics({
      ...layout,
      testHooks: { afterRowsInserted: () => { throw new Error('injected import failure'); } },
    })).rejects.toThrow('injected import failure');
    expect(metricRowCount(layout.databasePath)).toBe(0);
    expect(migrationRow(layout.databasePath)).toMatchObject({ status: 'failed' });

    const retry = await importLegacyMetrics(layout);
    expect(retry.status).toBe('complete');
    expect(metricRowCount(layout.databasePath)).toBe(3);
  });

  it('coordinates two independent OS processes without duplicate counters', async () => {
    const layout = freshLayout();
    writeLegacy(layout.metricsFile);

    const results = await Promise.all([runImportChild(layout), runImportChild(layout)]);
    expect(results.map((result) => result.status).sort()).toEqual(['already_complete', 'complete']);
    expect(metricRowCount(layout.databasePath)).toBe(3);
    expect(migrationRow(layout.databasePath)).toMatchObject({ status: 'complete', imported_row_count: 3 });
  }, 30_000);
});

describe('legacy metrics export', () => {
  it('exports legacy-equivalent JSON and re-imports to identical normalized rows', async () => {
    const source = freshLayout();
    writeLegacy(source.metricsFile);
    await importLegacyMetrics(source);
    const output = path.join(source.home, 'exported-metrics.json');

    const exported = exportLegacyMetrics({ databasePath: source.databasePath, outputPath: output });
    expect(exported.status).toBe('created');
    expect(JSON.parse(fs.readFileSync(output, 'utf8'))).toEqual(createLegacyMetrics());

    const destination = freshLayout();
    fs.copyFileSync(output, destination.metricsFile);
    await importLegacyMetrics(destination);
    const first = SqliteMetricsStore.open(source.databasePath);
    const second = SqliteMetricsStore.open(destination.databasePath);
    expect(second.readMetrics()).toEqual(first.readMetrics());
    first.close();
    second.close();
  });

  it('refuses to overwrite an existing output by default', async () => {
    const layout = freshLayout();
    writeLegacy(layout.metricsFile);
    await importLegacyMetrics(layout);
    const output = path.join(layout.home, 'existing.json');
    fs.writeFileSync(output, 'keep-me');

    expect(() => exportLegacyMetrics({ databasePath: layout.databasePath, outputPath: output })).toThrow(/already exists/i);
    expect(fs.readFileSync(output, 'utf8')).toBe('keep-me');
  });

  it('explicitly replaces an output only after creating a verified backup', async () => {
    const layout = freshLayout();
    writeLegacy(layout.metricsFile);
    await importLegacyMetrics(layout);
    const output = path.join(layout.home, 'metrics.rollback.json');
    const old = Buffer.from('{"old":true}');
    fs.writeFileSync(output, old);

    const result = exportLegacyMetrics({
      databasePath: layout.databasePath,
      outputPath: output,
      replace: true,
      nowMs: () => Date.parse('2026-09-16T09:10:11.000Z'),
    });
    expect(result.status).toBe('replaced');
    expect(result.backupPath).toMatch(/metrics\.rollback\.json\.pre-export-20260916-091011\.bak$/);
    expect(fs.readFileSync(result.backupPath!)).toEqual(old);
    expect(JSON.parse(fs.readFileSync(output, 'utf8'))).toEqual(createLegacyMetrics());
  });

  it('removes its unique temporary file after an injected export failure', async () => {
    const layout = freshLayout();
    writeLegacy(layout.metricsFile);
    await importLegacyMetrics(layout);
    const output = path.join(layout.home, 'failed-export.json');

    expect(() => exportLegacyMetrics({
      databasePath: layout.databasePath,
      outputPath: output,
      testHooks: { afterTemporaryWrite: () => { throw new Error('injected export failure'); } },
    })).toThrow('injected export failure');
    expect(fs.existsSync(output)).toBe(false);
    expect(fs.readdirSync(layout.home).filter((name) => name.includes('.tmp.'))).toEqual([]);
  });
});
