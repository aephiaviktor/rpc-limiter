import { afterEach, describe, expect, it, vi } from 'vitest';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { importLegacyMetrics } from '../src/sqlite-migration';
import { runCli } from '../src/cli';
import { resolvePaths } from '../src';
import { DEFAULT_METRICS_RETENTION } from '../src/metrics';

vi.setConfig({ testTimeout: 30_000, hookTimeout: 30_000 });

const homes: string[] = [];

function freshHome(): string {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'rpc_limiter_cli_test_'));
  homes.push(home);
  return home;
}

function legacyMetricsJson(): string {
  return JSON.stringify({
    version: 1,
    updatedAtMs: Date.parse('2026-09-16T08:00:00.000Z'),
    retention: DEFAULT_METRICS_RETENTION,
    minutes: {
      '2026-09-16T08:00': {
        'GM%20Market%20Bot|main|rpc%3Ashared|GET_BALANCE|main': {
          app: 'GM Market Bot', profile: 'main', bucket: 'rpc:shared', method: 'GET_BALANCE', provider: 'main',
          count: 3, waitedCount: 1, totalWaitMs: 40, maxWaitMs: 40, rejectedCount: 0,
          lastAtMs: Date.parse('2026-09-16T08:00:59.000Z'),
        },
      },
    },
    hours: {
      '2026-09-16T08': {
        'GM%20Market%20Bot|main|rpc%3Ashared|GET_BALANCE|main': {
          app: 'GM Market Bot', profile: 'main', bucket: 'rpc:shared', method: 'GET_BALANCE', provider: 'main',
          count: 8, waitedCount: 2, totalWaitMs: 90, maxWaitMs: 50, rejectedCount: 1,
          lastAtMs: Date.parse('2026-09-16T08:59:59.000Z'),
        },
      },
    },
    days: {
      '2026-09-16': {
        'GM%20Market%20Bot|main|rpc%3Ashared|GET_BALANCE|main': {
          app: 'GM Market Bot', profile: 'main', bucket: 'rpc:shared', method: 'GET_BALANCE', provider: 'main',
          count: 20, waitedCount: 3, totalWaitMs: 200, maxWaitMs: 80, rejectedCount: 2,
          lastAtMs: Date.parse('2026-09-16T12:59:59.000Z'),
        },
      },
    },
  }, null, 2);
}

function capture(): { stdout: string; stderr: string; writeOut: (text: string) => void; writeErr: (text: string) => void } {
  const captureOut = { stdout: '', stderr: '' };
  return {
    get stdout() { return captureOut.stdout; },
    get stderr() { return captureOut.stderr; },
    writeOut: (text: string) => { captureOut.stdout += text; },
    writeErr: (text: string) => { captureOut.stderr += text; },
  };
}

afterEach(() => {
  while (homes.length > 0) fs.rmSync(homes.pop()!, { recursive: true, force: true });
});

describe('rpc-limiter CLI metrics reporting', () => {
  it('reads current metrics from SQLite once migration is complete', async () => {
    const home = freshHome();
    const paths = resolvePaths(home);
    fs.writeFileSync(paths.metricsFile, legacyMetricsJson());
    await importLegacyMetrics({ databasePath: paths.databasePath, metricsFile: paths.metricsFile, metricsLockfile: paths.metricsLockfile });

    const io = capture();
    const exitCode = runCli(['metrics'], { paths, now: () => Date.parse('2026-09-16T13:00:00Z'), stdout: io.writeOut, stderr: io.writeErr });
    expect(exitCode).toBe(0);
    expect(io.stdout).toContain('Metrics source: SQLite');
    expect(io.stdout).toContain('GET_BALANCE');
  });

  it('provides a read-only legacy JSON report before migration when no database exists', () => {
    const home = freshHome();
    const paths = resolvePaths(home);
    fs.writeFileSync(paths.metricsFile, legacyMetricsJson());

    const io = capture();
    const exitCode = runCli(['metrics'], { paths, now: () => Date.parse('2026-09-16T13:00:00Z'), stdout: io.writeOut, stderr: io.writeErr });
    expect(exitCode).toBe(0);
    expect(io.stdout).toContain('legacy metrics.json (pre-migration, read-only)');
    expect(io.stdout).toContain('GET_BALANCE');
  });

  it('fails clearly before migration when neither SQLite nor legacy JSON exists', () => {
    const home = freshHome();
    const paths = resolvePaths(home);

    const io = capture();
    const exitCode = runCli(['metrics'], { paths, now: () => Date.parse('2026-09-16T13:00:00Z'), stdout: io.writeOut, stderr: io.writeErr });
    expect(exitCode).toBe(1);
    expect(io.stderr).toContain('no legacy metrics.json exists');
  });

  it('rejects an old SQLite runtime before opening the database', async () => {
    const home = freshHome();
    const paths = resolvePaths(home);
    fs.writeFileSync(paths.metricsFile, legacyMetricsJson());
    await importLegacyMetrics({ databasePath: paths.databasePath, metricsFile: paths.metricsFile, metricsLockfile: paths.metricsLockfile });

    const io = capture();
    const exitCode = runCli(['metrics'], { paths, stdout: io.writeOut, stderr: io.writeErr, sqliteVersion: '3.50.0' });
    expect(exitCode).toBe(1);
    expect(io.stderr).toContain('SQLite 3.51.3 or newer is required');
  });
});

describe('rpc-limiter CLI metrics export', () => {
  it('refuses to export without the explicit all-bots-stopped confirmation', async () => {
    const home = freshHome();
    const paths = resolvePaths(home);
    fs.writeFileSync(paths.metricsFile, legacyMetricsJson());
    await importLegacyMetrics({ databasePath: paths.databasePath, metricsFile: paths.metricsFile, metricsLockfile: paths.metricsLockfile });
    const output = path.join(home, 'export.json');

    const io = capture();
    const exitCode = runCli(['metrics', 'export', `--output=${output}`], { paths, stdout: io.writeOut, stderr: io.writeErr });
    expect(exitCode).toBe(2);
    expect(io.stderr).toContain('GM and all three LM bots must be stopped');
    expect(io.stderr).toContain('Refusing export without --confirm-all-bots-stopped');
    expect(fs.existsSync(output)).toBe(false);
  });

  it('exports the legacy structure only after confirmation and preserves replacement semantics', async () => {
    const home = freshHome();
    const paths = resolvePaths(home);
    fs.writeFileSync(paths.metricsFile, legacyMetricsJson());
    await importLegacyMetrics({ databasePath: paths.databasePath, metricsFile: paths.metricsFile, metricsLockfile: paths.metricsLockfile });
    const output = path.join(home, 'rollback.json');

    const io = capture();
    const exitCode = runCli(['metrics', 'export', `--output=${output}`, '--confirm-all-bots-stopped'], { paths, stdout: io.writeOut, stderr: io.writeErr });
    expect(exitCode).toBe(0);
    expect(io.stdout).toContain('created legacy metrics export');
    const exported = JSON.parse(fs.readFileSync(output, 'utf8'));
    expect(exported).toMatchObject({ version: 1, minutes: expect.any(Object), hours: {}, days: {} });
    expect(Object.values(exported.minutes['2026-09-16T08:00'])[0]).toMatchObject({ count: 3, totalWaitMs: 40 });
  });

  it('does not add any delete command to the CLI surface', () => {
    const home = freshHome();
    const paths = resolvePaths(home);
    const io = capture();
    const exitCode = runCli(['help'], { paths, stdout: io.writeOut, stderr: io.writeErr });
    expect(exitCode).toBe(0);
    const lower = io.stdout.toLowerCase();
    expect(lower).not.toMatch(/\bdelete\b/);
    expect(lower).not.toMatch(/\bremove\b/);
    expect(lower).not.toContain('--delete');
  });
});