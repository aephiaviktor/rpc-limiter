#!/usr/bin/env node
import * as fs from 'fs';
import { resolvePaths, RpcLimiterPaths } from './paths';
import { RpcLimiterState, DEFAULT_CONFIG, DEFAULT_BUCKET, STATE_VERSION } from './types';
import { buildMetricsComparison, formatMetricsComparison, readMetrics } from './metrics';
import { SqliteMetricsStore, verifySqliteRuntimeVersion } from './sqlite-metrics';
import { exportLegacyMetrics } from './sqlite-migration';

const HELP = `rpc-limiter — cross-process RPC rate limiter for shared Helius keys

Usage:
  rpc-limiter status
  rpc-limiter dump
  rpc-limiter set <key>=<value> [<key>=<value> ...]
  rpc-limiter reset
  rpc-limiter path
  rpc-limiter metrics [--json] [--limit=<n>]
  rpc-limiter metrics export --output=<path> --confirm-all-bots-stopped [--replace]

Keys for 'set':
  enabled=true|false
  providers.main.rpcBaseUrl=<url>
  providers.main.apiKey=<value>
  providers.fallback.rpcBaseUrl=<url>
  providers.fallback.apiKey=<value>
  buckets.rpc:shared.intervalMs=<ms>
  limits.maxExclusiveMs=<ms>
  limits.minNormalMsBetweenExclusives=<ms>
  limits.cooldownMs=<ms>
  limits.failureThreshold=<n>

Env:
  RPC_LIMITER_HOME  Override shared state directory (default: ~/.rpc_limiter)

Examples:
  rpc-limiter set providers.main.apiKey=*** providers.main.rpcBaseUrl=https://mainnet.helius-rpc.com
  rpc-limiter set providers.fallback.apiKey=*** providers.fallback.rpcBaseUrl=https://mainnet.helius-rpc.com
  rpc-limiter set buckets.rpc:shared.intervalMs=200
  rpc-limiter status
  rpc-limiter metrics
`;

function readStateFile(file: string): RpcLimiterState {
  if (!fs.existsSync(file)) {
    return {
      ...DEFAULT_CONFIG,
      providers: {
        main: { ...DEFAULT_CONFIG.providers.main },
        fallback: { ...DEFAULT_CONFIG.providers.fallback },
      },
      providersRoundRobinCounter: 0,
      buckets: { 'rpc:shared': { ...DEFAULT_BUCKET } },
      exclusive: null,
      lastExclusiveEndedAtMs: null,
      revision: 0,
    };
  }
  const text = fs.readFileSync(file, 'utf8');
  return JSON.parse(text) as RpcLimiterState;
}

function writeStateFile(file: string, state: RpcLimiterState): void {
  const tmp = `${file}.tmp.${process.pid}`;
  fs.writeFileSync(tmp, JSON.stringify(state, null, 2));
  fs.renameSync(tmp, file);
}

function setDeep(obj: any, dottedKey: string, value: string): void {
  const parts = dottedKey.split('.');
  let cursor = obj;
  for (let i = 0; i < parts.length - 1; i++) {
    const k = parts[i];
    if (typeof cursor[k] !== 'object' || cursor[k] === null) {
      cursor[k] = {};
    }
    cursor = cursor[k];
  }
  const last = parts[parts.length - 1];
  // Coerce numbers
  if (/^-?\d+(\.\d+)?$/.test(value)) {
    cursor[last] = Number(value);
  } else if (value === 'true' || value === 'false') {
    cursor[last] = value === 'true';
  } else {
    cursor[last] = value;
  }
}

function getDeep(obj: any, dottedKey: string): any {
  return dottedKey.split('.').reduce((acc, k) => (acc != null ? acc[k] : undefined), obj);
}

export interface CliDependencies {
  paths?: RpcLimiterPaths;
  stdout?: (text: string) => void;
  stderr?: (text: string) => void;
  now?: () => number;
  sqliteVersion?: string;
}

export function runCli(argv: string[], dependencies: CliDependencies = {}): number {
  const cmd = argv[0];
  const paths = dependencies.paths ?? resolvePaths();
  const stdout = dependencies.stdout ?? ((text: string) => process.stdout.write(text));
  const stderr = dependencies.stderr ?? ((text: string) => process.stderr.write(text));
  const now = dependencies.now ?? Date.now;

  if (!cmd || cmd === 'help' || cmd === '--help' || cmd === '-h') {
    stdout(HELP);
    return 0;
  }

  if (cmd === 'path') {
    stdout(JSON.stringify(paths, null, 2) + '\n');
    return 0;
  }

  if (cmd === 'status') {
    const state = readStateFile(paths.stateFile);
    stdout(JSON.stringify(state, null, 2) + '\n');
    stdout('\n--- summary ---\n');
    for (const id of ['main', 'fallback'] as const) {
      const p = state.providers[id];
      const url = p.rpcBaseUrl || '(unset)';
      const inCd = !!(p.cooldownUntilMs && p.cooldownUntilMs > Date.now());
      const quotaExhausted = !!(p.quotaExhaustedUntilMs && p.quotaExhaustedUntilMs > Date.now());
      let line = `provider ${id}: ${url} failures=${p.failures}`;
      if (inCd) line += ` (cooldown until ${new Date(p.cooldownUntilMs!).toISOString()})`;
      if (quotaExhausted) line += ` (quota exhausted until ${new Date(p.quotaExhaustedUntilMs!).toISOString()})`;
      stdout(line + '\n');
    }
    stdout(`round-robin counter: ${state.providersRoundRobinCounter}\n`);
    if (state.exclusive) {
      stdout(`exclusive held by: ${state.exclusive.ownerId} label=${state.exclusive.label} until=${new Date(state.exclusive.untilMs).toISOString()}\n`);
    } else {
      stdout('no exclusive held\n');
    }
    return 0;
  }

  if (cmd === 'metrics') {
    if (argv[1] === 'export') {
      stderr('WARNING: GM and all three LM bots must be stopped before rollback/export.\n');
      if (!argv.includes('--confirm-all-bots-stopped')) {
        stderr('Refusing export without --confirm-all-bots-stopped.\n');
        return 2;
      }
      const outputArg = argv.find((arg) => arg.startsWith('--output='));
      const outputPath = outputArg?.slice('--output='.length);
      if (!outputPath) {
        stderr('metrics export: --output=<path> is required.\n');
        return 2;
      }
      try {
        if (dependencies.sqliteVersion) verifySqliteRuntimeVersion(dependencies.sqliteVersion);
        const result = exportLegacyMetrics({
          databasePath: paths.databasePath,
          outputPath,
          replace: argv.includes('--replace'),
          nowMs: now,
        });
        stdout(`${result.status} legacy metrics export: ${result.outputPath} (${result.rowCount} rows)\n`);
        if (result.backupPath) stdout(`verified replaced-file backup: ${result.backupPath}\n`);
        return 0;
      } catch (error) {
        stderr(`metrics export failed: ${errorMessage(error)}\n`);
        return 1;
      }
    }

    const json = argv.includes('--json');
    const limitArg = argv.find((arg) => arg.startsWith('--limit='));
    const limit = limitArg ? Math.max(1, Number(limitArg.slice('--limit='.length)) || 20) : 20;
    try {
      const { metrics, source } = readMetricsForCli(paths, now(), dependencies.sqliteVersion);
      const report = buildMetricsComparison(metrics, now(), limit);
      if (!json) stdout(`Metrics source: ${source}\n`);
      stdout(json ? JSON.stringify(report, null, 2) + '\n' : formatMetricsComparison(report));
      return 0;
    } catch (error) {
      stderr(`metrics report failed: ${errorMessage(error)}\n`);
      return 1;
    }
  }

  if (cmd === 'dump') {
    const state = readStateFile(paths.stateFile);
    stdout('--- state.json ---\n');
    stdout(JSON.stringify(state, null, 2) + '\n');
    stdout('--- bucket summary ---\n');
    for (const [name, b] of Object.entries(state.buckets)) {
      stdout(`${name}: nextSlotMs=${b.nextSlotMs} intervalMs=${b.intervalMs}\n`);
    }
    stdout('--- provider summary ---\n');
    for (const id of ['main', 'fallback'] as const) {
      const p = state.providers[id];
      const inCd = !!(p.cooldownUntilMs && p.cooldownUntilMs > Date.now());
      const quotaExhausted = !!(p.quotaExhaustedUntilMs && p.quotaExhaustedUntilMs > Date.now());
      let line = `${id}: url=${p.rpcBaseUrl || '(unset)'} failures=${p.failures}`;
      if (inCd) line += ` cooldownUntil=${new Date(p.cooldownUntilMs!).toISOString()}`;
      if (quotaExhausted) line += ` quotaExhaustedUntil=${new Date(p.quotaExhaustedUntilMs!).toISOString()}`;
      stdout(line + '\n');
    }
    if (state.exclusive) {
      stdout('--- exclusive held ---\n');
      stdout(JSON.stringify(state.exclusive, null, 2) + '\n');
    } else {
      stdout('--- no exclusive held ---\n');
    }
    return 0;
  }

  if (cmd === 'reset') {
    const fresh: RpcLimiterState = {
      ...DEFAULT_CONFIG,
      providers: {
        main: { ...DEFAULT_CONFIG.providers.main },
        fallback: { ...DEFAULT_CONFIG.providers.fallback },
      },
      providersRoundRobinCounter: 0,
      buckets: { 'rpc:shared': { ...DEFAULT_BUCKET } },
      exclusive: null,
      lastExclusiveEndedAtMs: null,
      revision: 0,
    };
    writeStateFile(paths.stateFile, fresh);
    stdout('state.json reset to defaults\n');
    return 0;
  }

  if (cmd === 'set') {
    const pairs = argv.slice(1);
    if (pairs.length === 0) {
      stderr('set: missing key=value pairs\n');
      return 2;
    }
    const state = readStateFile(paths.stateFile);
    for (const pair of pairs) {
      const eq = pair.indexOf('=');
      if (eq <= 0) {
        stderr(`set: invalid argument '${pair}'\n`);
        return 2;
      }
      const key = pair.slice(0, eq);
      const value = pair.slice(eq + 1);
      setDeep(state, key, value);
      stdout(`set ${key}=${value}\n`);
    }
    writeStateFile(paths.stateFile, state);
    return 0;
  }

  stderr(`rpc-limiter: unknown command '${cmd}'\n`);
  stderr(HELP);
  return 2;
}

function readMetricsForCli(
  paths: RpcLimiterPaths,
  nowMs: number,
  sqliteVersion?: string,
): { metrics: ReturnType<typeof readMetrics>; source: string } {
  if (fs.existsSync(paths.databasePath)) {
    if (sqliteVersion) verifySqliteRuntimeVersion(sqliteVersion);
    const store = SqliteMetricsStore.open(paths.databasePath);
    try {
      const status = store.getLegacyMigrationStatus();
      if (status !== 'complete' && status !== 'complete_no_source') {
        throw new Error(`SQLite metrics migration is not complete (status: ${status ?? 'missing'}).`);
      }
      return { metrics: store.readMetrics(), source: 'SQLite' };
    } finally {
      store.close();
    }
  }

  if (!fs.existsSync(paths.metricsFile)) {
    throw new Error('SQLite metrics migration has not run and no legacy metrics.json exists.');
  }
  const parsed = JSON.parse(fs.readFileSync(paths.metricsFile, 'utf8')) as ReturnType<typeof readMetrics>;
  if (!parsed || parsed.version !== 1) throw new Error('Legacy metrics.json is invalid or unsupported.');
  return { metrics: parsed, source: 'legacy metrics.json (pre-migration, read-only)' };
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

if (require.main === module) {
  try {
    process.exitCode = runCli(process.argv.slice(2));
  } catch (error) {
    process.stderr.write(`rpc-limiter failed: ${errorMessage(error)}\n`);
    process.exitCode = 1;
  }
}
