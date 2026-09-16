import packageJson from '../package.json';
import { DEFAULT_METRICS_RETENTION, normalizeRpcMethod } from './metrics';
import type { RpcMetricCounter, RpcMetricSample, RpcMetricsState } from './metrics';

type SqliteModule = typeof import('node:sqlite');
type DatabaseSync = import('node:sqlite').DatabaseSync;
type WindowType = 'minute' | 'hour' | 'day';

export const MINIMUM_SQLITE_VERSION = '3.51.3';
export const SQLITE_METRICS_SCHEMA_VERSION = 1;

const MINUTE_MS = 60_000;
const HOUR_MS = 60 * MINUTE_MS;
const DAY_MS = 24 * HOUR_MS;
const BUSY_TIMEOUT_MS = 25;
const WAL_AUTOCHECKPOINT_PAGES = 256;
const JOURNAL_SIZE_LIMIT_BYTES = 8_388_608;
const PRUNE_INTERVAL_MS = 5 * 60_000;
const CHECKPOINT_INTERVAL_MS = 60 * 60_000;
const QUICK_CHECK_INTERVAL_MS = 24 * 60 * 60_000;

const REQUIRED_COLUMNS: Record<string, string[]> = {
  schema_migrations: ['schema_version', 'migration_name', 'applied_at_ms', 'package_version', 'sqlite_version'],
  metrics_state: [
    'singleton_id',
    'legacy_format_version',
    'updated_at_ms',
    'minute_retention_ms',
    'hour_retention_ms',
    'day_retention_ms',
  ],
  metric_windows: [
    'window_type',
    'window_start_ms',
    'app',
    'profile',
    'bucket',
    'method',
    'provider',
    'count',
    'waited_count',
    'total_wait_ms',
    'max_wait_ms',
    'rejected_count',
    'last_event_ms',
  ],
  legacy_metrics_migration: [
    'migration_name',
    'status',
    'source_path',
    'source_size_bytes',
    'source_mtime_ms',
    'source_sha256',
    'backup_path',
    'started_at_ms',
    'completed_at_ms',
    'importer_id',
    'source_entry_count',
    'expected_distinct_row_count',
    'imported_row_count',
    'source_count',
    'imported_count',
    'source_waited_count',
    'imported_waited_count',
    'source_total_wait_ms',
    'imported_total_wait_ms',
    'source_rejected_count',
    'imported_rejected_count',
    'source_rows_sha256',
    'imported_rows_sha256',
    'last_error_code',
    'last_error_message',
  ],
  maintenance_state: [
    'singleton_id',
    'last_prune_ms',
    'last_checkpoint_ms',
    'last_quick_check_ms',
    'last_export_ms',
    'last_export_path',
    'dropped_sample_count',
    'last_drop_ms',
  ],
};

const CREATE_SCHEMA_SQL = `
CREATE TABLE schema_migrations (
  schema_version INTEGER PRIMARY KEY,
  migration_name TEXT NOT NULL UNIQUE,
  applied_at_ms INTEGER NOT NULL,
  package_version TEXT NOT NULL,
  sqlite_version TEXT NOT NULL
) STRICT;

CREATE TABLE metrics_state (
  singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
  legacy_format_version INTEGER NOT NULL,
  updated_at_ms INTEGER NOT NULL,
  minute_retention_ms INTEGER NOT NULL,
  hour_retention_ms INTEGER NOT NULL,
  day_retention_ms INTEGER NOT NULL
) STRICT;

CREATE TABLE metric_windows (
  window_type TEXT NOT NULL CHECK (window_type IN ('minute', 'hour', 'day')),
  window_start_ms INTEGER NOT NULL,
  app TEXT NOT NULL,
  profile TEXT NOT NULL,
  bucket TEXT NOT NULL,
  method TEXT NOT NULL,
  provider TEXT NOT NULL CHECK (provider IN ('main', 'fallback')),
  count INTEGER NOT NULL CHECK (count >= 0),
  waited_count INTEGER NOT NULL CHECK (waited_count >= 0),
  total_wait_ms INTEGER NOT NULL CHECK (total_wait_ms >= 0),
  max_wait_ms INTEGER NOT NULL CHECK (max_wait_ms >= 0),
  rejected_count INTEGER NOT NULL CHECK (rejected_count >= 0),
  last_event_ms INTEGER NOT NULL,
  PRIMARY KEY (window_type, window_start_ms, app, profile, bucket, method, provider)
) STRICT, WITHOUT ROWID;

CREATE TABLE legacy_metrics_migration (
  migration_name TEXT PRIMARY KEY,
  status TEXT NOT NULL CHECK (status IN ('pending', 'importing', 'complete', 'complete_no_source', 'failed')),
  source_path TEXT NOT NULL,
  source_size_bytes INTEGER,
  source_mtime_ms INTEGER,
  source_sha256 TEXT,
  backup_path TEXT UNIQUE,
  started_at_ms INTEGER,
  completed_at_ms INTEGER,
  importer_id TEXT,
  source_entry_count INTEGER,
  expected_distinct_row_count INTEGER,
  imported_row_count INTEGER,
  source_count INTEGER,
  imported_count INTEGER,
  source_waited_count INTEGER,
  imported_waited_count INTEGER,
  source_total_wait_ms INTEGER,
  imported_total_wait_ms INTEGER,
  source_rejected_count INTEGER,
  imported_rejected_count INTEGER,
  source_rows_sha256 TEXT,
  imported_rows_sha256 TEXT,
  last_error_code TEXT,
  last_error_message TEXT
) STRICT;

CREATE TABLE maintenance_state (
  singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
  last_prune_ms INTEGER NOT NULL,
  last_checkpoint_ms INTEGER NOT NULL,
  last_quick_check_ms INTEGER NOT NULL,
  last_export_ms INTEGER,
  last_export_path TEXT,
  dropped_sample_count INTEGER NOT NULL DEFAULT 0,
  last_drop_ms INTEGER
) STRICT;
`;

const UPSERT_SAMPLE_SQL = `
INSERT INTO metric_windows (
  window_type, window_start_ms, app, profile, bucket, method, provider,
  count, waited_count, total_wait_ms, max_wait_ms, rejected_count, last_event_ms
) VALUES
  ('minute', :minute_start_ms, :app, :profile, :bucket, :method, :provider,
   :count_inc, :waited_inc, :wait_ms, :wait_ms, :rejected_inc, :event_ms),
  ('hour', :hour_start_ms, :app, :profile, :bucket, :method, :provider,
   :count_inc, :waited_inc, :wait_ms, :wait_ms, :rejected_inc, :event_ms),
  ('day', :day_start_ms, :app, :profile, :bucket, :method, :provider,
   :count_inc, :waited_inc, :wait_ms, :wait_ms, :rejected_inc, :event_ms)
ON CONFLICT(window_type, window_start_ms, app, profile, bucket, method, provider)
DO UPDATE SET
  count = metric_windows.count + excluded.count,
  waited_count = metric_windows.waited_count + excluded.waited_count,
  total_wait_ms = metric_windows.total_wait_ms + excluded.total_wait_ms,
  max_wait_ms = MAX(metric_windows.max_wait_ms, excluded.max_wait_ms),
  rejected_count = metric_windows.rejected_count + excluded.rejected_count,
  last_event_ms = MAX(metric_windows.last_event_ms, excluded.last_event_ms)
`;

interface MetricWindowRow {
  window_type: WindowType;
  window_start_ms: number;
  app: string;
  profile: string;
  bucket: string;
  method: string;
  provider: 'main' | 'fallback';
  count: number;
  waited_count: number;
  total_wait_ms: number;
  max_wait_ms: number;
  rejected_count: number;
  last_event_ms: number;
}

interface MetricsStateRow {
  legacy_format_version: number;
  updated_at_ms: number;
  minute_retention_ms: number;
  hour_retention_ms: number;
  day_retention_ms: number;
}

export interface SqliteMetricsPragmas {
  journalMode: string;
  foreignKeys: number;
  synchronous: number;
  busyTimeout: number;
  walAutocheckpoint: number;
  journalSizeLimit: number;
}

export interface TimestampedRpcMetricSample {
  sample: RpcMetricSample;
  atMs: number;
}

export interface SqliteMaintenanceResult {
  pruned: boolean;
  prunedRows: number;
  checkpointed: boolean;
  quickChecked: boolean;
}

export function verifySqliteRuntimeVersion(version: string): string {
  const match = /^(\d+)\.(\d+)\.(\d+)$/.exec(String(version).trim());
  if (!match) throw new Error(`Invalid SQLite version: ${version}`);

  const actual = match.slice(1).map(Number);
  const minimum = MINIMUM_SQLITE_VERSION.split('.').map(Number);
  for (let index = 0; index < minimum.length; index += 1) {
    if (actual[index] > minimum[index]) return version;
    if (actual[index] < minimum[index]) {
      throw new Error(`SQLite ${MINIMUM_SQLITE_VERSION} or newer is required; found ${version}`);
    }
  }
  return version;
}

export class SqliteMetricsStore {
  private database: DatabaseSync | null = null;

  private constructor(readonly databasePath: string) {}

  static open(databasePath: string): SqliteMetricsStore {
    if (!databasePath) throw new Error('An explicit SQLite metrics database path is required.');
    const store = new SqliteMetricsStore(databasePath);
    store.reopen();
    return store;
  }

  reopen(): void {
    if (this.database) return;

    const sqlite = process.getBuiltinModule('node:sqlite') as SqliteModule | undefined;
    if (!sqlite) throw new Error('The node:sqlite runtime is unavailable.');

    const database = new sqlite.DatabaseSync(this.databasePath, {
      timeout: BUSY_TIMEOUT_MS,
      enableForeignKeyConstraints: true,
    });
    this.database = database;

    try {
      const versionRow = database.prepare('SELECT sqlite_version() AS version').get() as { version: string };
      const sqliteVersion = verifySqliteRuntimeVersion(versionRow.version);
      this.initializeOrValidateSchema(database, sqliteVersion);
    } catch (error) {
      this.database = null;
      database.close();
      throw error;
    }
  }

  close(): void {
    if (!this.database) return;
    const database = this.database;
    this.database = null;
    database.close();
  }

  record(sample: RpcMetricSample, nowMs: number = Date.now()): void {
    this.recordBatch([{ sample, atMs: nowMs }]);
  }

  recordBatch(
    samples: readonly TimestampedRpcMetricSample[],
    droppedSampleCount: number = 0,
    lastDropMs?: number,
  ): void {
    if (samples.length === 0 && droppedSampleCount === 0) return;
    if (!Number.isSafeInteger(droppedSampleCount) || droppedSampleCount < 0) {
      throw new Error('Dropped sample count must be a non-negative safe integer.');
    }
    const database = this.requireDatabase();
    database.exec('BEGIN IMMEDIATE');
    try {
      const upsert = database.prepare(UPSERT_SAMPLE_SQL);
      let latestAtMs = 0;
      for (const entry of samples) {
        const normalized = normalizeSample(entry.sample);
        const waitMs = normalized.waitMs;
        latestAtMs = Math.max(latestAtMs, entry.atMs);
        upsert.run({
          minute_start_ms: floorWindow(entry.atMs, MINUTE_MS),
          hour_start_ms: floorWindow(entry.atMs, HOUR_MS),
          day_start_ms: startOfUtcDay(entry.atMs),
          app: normalized.app,
          profile: normalized.profile,
          bucket: normalized.bucket,
          method: normalized.method,
          provider: normalized.provider,
          count_inc: normalized.rejected ? 0 : 1,
          waited_inc: waitMs > 0 ? 1 : 0,
          wait_ms: waitMs,
          rejected_inc: normalized.rejected ? 1 : 0,
          event_ms: entry.atMs,
        });
      }
      if (samples.length > 0) {
        database.prepare(`
          UPDATE metrics_state SET updated_at_ms = MAX(updated_at_ms, ?) WHERE singleton_id = 1
        `).run(latestAtMs);
      }
      if (droppedSampleCount > 0) {
        database.prepare(`
          UPDATE maintenance_state
          SET dropped_sample_count = dropped_sample_count + ?,
              last_drop_ms = MAX(COALESCE(last_drop_ms, 0), ?)
          WHERE singleton_id = 1
        `).run(droppedSampleCount, lastDropMs ?? Date.now());
      }
      database.exec('COMMIT');
    } catch (error) {
      rollback(database);
      throw error;
    }
  }

  readMetrics(): RpcMetricsState {
    const database = this.requireDatabase();
    const state = database.prepare(`
      SELECT legacy_format_version, updated_at_ms, minute_retention_ms, hour_retention_ms, day_retention_ms
      FROM metrics_state
      WHERE singleton_id = 1
    `).get() as unknown as MetricsStateRow | undefined;
    if (!state || state.legacy_format_version !== 1) {
      throw new Error('SQLite metrics state is missing or has an unsupported legacy format version.');
    }

    const metrics: RpcMetricsState = {
      version: 1,
      updatedAtMs: state.updated_at_ms,
      retention: {
        minuteMs: state.minute_retention_ms,
        hourMs: state.hour_retention_ms,
        dayMs: state.day_retention_ms,
      },
      minutes: {},
      hours: {},
      days: {},
    };

    const rows = database.prepare(`
      SELECT window_type, window_start_ms, app, profile, bucket, method, provider,
             count, waited_count, total_wait_ms, max_wait_ms, rejected_count, last_event_ms
      FROM metric_windows
      ORDER BY window_type, window_start_ms, app, profile, bucket, method, provider
    `).all() as unknown as MetricWindowRow[];

    for (const row of rows) {
      const windows = row.window_type === 'minute'
        ? metrics.minutes
        : row.window_type === 'hour'
          ? metrics.hours
          : metrics.days;
      const windowKey = formatWindowKey(row.window_type, row.window_start_ms);
      const counters = windows[windowKey] ?? {};
      windows[windowKey] = counters;
      counters[metricKey(row)] = rowToCounter(row);
    }

    return metrics;
  }

  prune(nowMs: number = Date.now()): number {
    const database = this.requireDatabase();
    database.exec('BEGIN IMMEDIATE');
    try {
      const deleted = this.pruneWithinTransaction(database, nowMs);
      database.exec('COMMIT');
      return deleted;
    } catch (error) {
      rollback(database);
      throw error;
    }
  }

  runDueMaintenance(nowMs: number = Date.now()): SqliteMaintenanceResult {
    const database = this.requireDatabase();
    let prunedRows = 0;
    const pruned = this.claimMaintenance(database, 'last_prune_ms', nowMs, PRUNE_INTERVAL_MS, () => {
      prunedRows = this.deleteExpiredRows(database, nowMs);
    });
    const checkpointed = this.claimMaintenance(database, 'last_checkpoint_ms', nowMs, CHECKPOINT_INTERVAL_MS);
    if (checkpointed) database.prepare('PRAGMA wal_checkpoint(PASSIVE)').get();
    const quickChecked = this.claimMaintenance(database, 'last_quick_check_ms', nowMs, QUICK_CHECK_INTERVAL_MS, () => {
      const row = database.prepare('PRAGMA quick_check').get() as Record<string, string>;
      if (String(row.quick_check) !== 'ok') throw new Error(`SQLite quick_check failed: ${row.quick_check}`);
    });
    return { pruned, prunedRows, checkpointed, quickChecked };
  }

  getLegacyMigrationStatus(): string | undefined {
    const row = this.requireDatabase().prepare(`
      SELECT status FROM legacy_metrics_migration WHERE migration_name = 'legacy-metrics-json-v1'
    `).get() as { status: string } | undefined;
    return row?.status;
  }

  getMaintenanceState(): Record<string, number | null> {
    return this.requireDatabase().prepare(`
      SELECT last_prune_ms, last_checkpoint_ms, last_quick_check_ms, dropped_sample_count, last_drop_ms
      FROM maintenance_state WHERE singleton_id = 1
    `).get() as Record<string, number | null>;
  }

  async runImmediateTransaction<T>(work: (database: DatabaseSync) => Promise<T> | T): Promise<T> {
    const database = this.requireDatabase();
    database.exec('BEGIN IMMEDIATE');
    try {
      const result = await work(database);
      database.exec('COMMIT');
      return result;
    } catch (error) {
      rollback(database);
      throw error;
    }
  }

  runReadTransaction<T>(work: () => T): T {
    const database = this.requireDatabase();
    database.exec('BEGIN');
    try {
      const result = work();
      database.exec('COMMIT');
      return result;
    } catch (error) {
      rollback(database);
      throw error;
    }
  }

  integrityCheck(): string {
    const row = this.requireDatabase().prepare('PRAGMA integrity_check').get() as Record<string, string>;
    return String(row.integrity_check);
  }

  getSchemaVersion(): number {
    return readPragmaNumber(this.requireDatabase(), 'user_version');
  }

  getPragmas(): SqliteMetricsPragmas {
    const database = this.requireDatabase();
    return {
      journalMode: readPragmaString(database, 'journal_mode'),
      foreignKeys: readPragmaNumber(database, 'foreign_keys'),
      synchronous: readPragmaNumber(database, 'synchronous'),
      busyTimeout: readPragmaNumber(database, 'busy_timeout'),
      walAutocheckpoint: readPragmaNumber(database, 'wal_autocheckpoint'),
      journalSizeLimit: readPragmaNumber(database, 'journal_size_limit'),
    };
  }

  listTables(): string[] {
    return (this.requireDatabase().prepare(`
      SELECT name FROM sqlite_schema
      WHERE type = 'table' AND name NOT LIKE 'sqlite_%'
      ORDER BY name
    `).all() as unknown as Array<{ name: string }>).map((row) => row.name);
  }

  private configureConnection(database: DatabaseSync): void {
    const journalMode = database.prepare('PRAGMA journal_mode = WAL').get() as { journal_mode: string };
    if (String(journalMode.journal_mode).toLowerCase() !== 'wal') {
      throw new Error(`SQLite WAL mode is required; received ${journalMode.journal_mode}`);
    }
    database.exec(`
      PRAGMA foreign_keys = ON;
      PRAGMA synchronous = NORMAL;
      PRAGMA busy_timeout = ${BUSY_TIMEOUT_MS};
      PRAGMA wal_autocheckpoint = ${WAL_AUTOCHECKPOINT_PAGES};
      PRAGMA journal_size_limit = ${JOURNAL_SIZE_LIMIT_BYTES};
    `);
  }

  private initializeOrValidateSchema(database: DatabaseSync, sqliteVersion: string): void {
    const schemaVersion = readPragmaNumber(database, 'user_version');
    if (schemaVersion === 0) {
      const existingTables = this.listTables();
      if (existingTables.length > 0) {
        throw new Error('Unsupported SQLite metrics schema version 0: database is not empty.');
      }
      this.configureConnection(database);
      this.createSchema(database, sqliteVersion);
      this.validateSchema(database);
      return;
    }
    if (schemaVersion !== SQLITE_METRICS_SCHEMA_VERSION) {
      throw new Error(`Unsupported SQLite metrics schema version ${schemaVersion}; expected ${SQLITE_METRICS_SCHEMA_VERSION}.`);
    }
    this.validateSchema(database);
    this.configureConnection(database);
  }

  private createSchema(database: DatabaseSync, sqliteVersion: string): void {
    database.exec('BEGIN IMMEDIATE');
    try {
      const currentVersion = readPragmaNumber(database, 'user_version');
      if (currentVersion === SQLITE_METRICS_SCHEMA_VERSION) {
        database.exec('COMMIT');
        return;
      }
      if (currentVersion !== 0 || this.listTables().length > 0) {
        throw new Error(`Unsupported SQLite metrics schema version ${currentVersion}: database changed during initialization.`);
      }
      database.exec(CREATE_SCHEMA_SQL);
      database.prepare(`
        INSERT INTO schema_migrations
          (schema_version, migration_name, applied_at_ms, package_version, sqlite_version)
        VALUES (?, ?, ?, ?, ?)
      `).run(
        SQLITE_METRICS_SCHEMA_VERSION,
        'initial-sqlite-metrics-schema',
        Date.now(),
        packageJson.version,
        sqliteVersion,
      );
      database.prepare(`
        INSERT INTO metrics_state
          (singleton_id, legacy_format_version, updated_at_ms, minute_retention_ms, hour_retention_ms, day_retention_ms)
        VALUES (1, 1, 0, ?, ?, ?)
      `).run(
        DEFAULT_METRICS_RETENTION.minuteMs,
        DEFAULT_METRICS_RETENTION.hourMs,
        DEFAULT_METRICS_RETENTION.dayMs,
      );
      database.prepare(`
        INSERT INTO maintenance_state
          (singleton_id, last_prune_ms, last_checkpoint_ms, last_quick_check_ms, dropped_sample_count)
        VALUES (1, 0, 0, 0, 0)
      `).run();
      database.exec(`PRAGMA user_version = ${SQLITE_METRICS_SCHEMA_VERSION}`);
      database.exec('COMMIT');
    } catch (error) {
      rollback(database);
      throw error;
    }
  }

  private validateSchema(database: DatabaseSync): void {
    const migration = database.prepare(`
      SELECT schema_version FROM schema_migrations
      WHERE schema_version = ? AND migration_name = ?
    `).get(SQLITE_METRICS_SCHEMA_VERSION, 'initial-sqlite-metrics-schema') as { schema_version: number } | undefined;
    if (!migration || migration.schema_version !== SQLITE_METRICS_SCHEMA_VERSION) {
      throw new Error('SQLite metrics schema migration metadata is missing or inconsistent.');
    }

    for (const [table, expectedColumns] of Object.entries(REQUIRED_COLUMNS)) {
      const actualColumns = (database.prepare(`PRAGMA table_info(${table})`).all() as unknown as Array<{ name: string }>)
        .map((row) => row.name);
      if (actualColumns.length !== expectedColumns.length || expectedColumns.some((column) => !actualColumns.includes(column))) {
        throw new Error(`SQLite metrics table ${table} does not match schema version ${SQLITE_METRICS_SCHEMA_VERSION}.`);
      }
    }
  }

  private pruneWithinTransaction(database: DatabaseSync, nowMs: number): number {
    const deleted = this.deleteExpiredRows(database, nowMs);
    database.prepare(`
      UPDATE maintenance_state SET last_prune_ms = MAX(last_prune_ms, ?) WHERE singleton_id = 1
    `).run(nowMs);
    return deleted;
  }

  private deleteExpiredRows(database: DatabaseSync, nowMs: number): number {
    const statement = database.prepare(`
      DELETE FROM metric_windows
      WHERE window_type = ? AND window_start_ms < ?
    `);
    const minute = statement.run('minute', nowMs - DEFAULT_METRICS_RETENTION.minuteMs);
    const hour = statement.run('hour', nowMs - DEFAULT_METRICS_RETENTION.hourMs);
    const day = statement.run('day', nowMs - DEFAULT_METRICS_RETENTION.dayMs);
    return Number(minute.changes) + Number(hour.changes) + Number(day.changes);
  }

  private claimMaintenance(
    database: DatabaseSync,
    column: 'last_prune_ms' | 'last_checkpoint_ms' | 'last_quick_check_ms',
    nowMs: number,
    intervalMs: number,
    work?: () => void,
  ): boolean {
    database.exec('BEGIN IMMEDIATE');
    try {
      const result = database.prepare(`
        UPDATE maintenance_state SET ${column} = ?
        WHERE singleton_id = 1 AND ${column} <= ?
      `).run(nowMs, nowMs - intervalMs);
      if (Number(result.changes) === 0) {
        database.exec('COMMIT');
        return false;
      }
      work?.();
      database.exec('COMMIT');
      return true;
    } catch (error) {
      rollback(database);
      throw error;
    }
  }

  private requireDatabase(): DatabaseSync {
    if (!this.database) throw new Error('SQLite metrics database is closed.');
    return this.database;
  }
}

function normalizeSample(sample: RpcMetricSample): Required<RpcMetricSample> {
  return {
    app: cleanLabel(sample.app, 'unknown-app'),
    profile: cleanLabel(sample.profile, 'default'),
    method: normalizeRpcMethod(sample.method),
    bucket: cleanLabel(sample.bucket, 'unknown-bucket'),
    provider: sample.provider === 'fallback' ? 'fallback' : 'main',
    waitMs: Math.max(0, Math.round(sample.waitMs ?? 0)),
    rejected: Boolean(sample.rejected),
  };
}

function cleanLabel(value: string | undefined, fallback: string): string {
  const cleaned = String(value ?? '').trim();
  return cleaned || fallback;
}

function floorWindow(nowMs: number, sizeMs: number): number {
  return Math.floor(nowMs / sizeMs) * sizeMs;
}

function startOfUtcDay(nowMs: number): number {
  const date = new Date(nowMs);
  return Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), date.getUTCDate());
}

function formatWindowKey(windowType: WindowType, startMs: number): string {
  const iso = new Date(startMs).toISOString();
  if (windowType === 'minute') return iso.slice(0, 16);
  if (windowType === 'hour') return iso.slice(0, 13);
  return iso.slice(0, 10);
}

function metricKey(labels: Pick<MetricWindowRow, 'app' | 'profile' | 'bucket' | 'method' | 'provider'>): string {
  return [labels.app, labels.profile, labels.bucket, labels.method, labels.provider]
    .map(encodeURIComponent)
    .join('|');
}

function rowToCounter(row: MetricWindowRow): RpcMetricCounter {
  return {
    app: row.app,
    profile: row.profile,
    method: row.method,
    bucket: row.bucket,
    provider: row.provider,
    count: row.count,
    waitedCount: row.waited_count,
    totalWaitMs: row.total_wait_ms,
    maxWaitMs: row.max_wait_ms,
    rejectedCount: row.rejected_count,
    lastAtMs: row.last_event_ms,
  };
}

function readPragmaNumber(database: DatabaseSync, pragma: string): number {
  return Number(Object.values(database.prepare(`PRAGMA ${pragma}`).get() as Record<string, number>)[0]);
}

function readPragmaString(database: DatabaseSync, pragma: string): string {
  return String(Object.values(database.prepare(`PRAGMA ${pragma}`).get() as Record<string, string>)[0]);
}

function rollback(database: DatabaseSync): void {
  try {
    database.exec('ROLLBACK');
  } catch {
    // Preserve the original failure when no transaction remains active.
  }
}
