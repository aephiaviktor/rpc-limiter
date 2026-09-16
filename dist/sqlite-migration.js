"use strict";
var __createBinding = (this && this.__createBinding) || (Object.create ? (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    var desc = Object.getOwnPropertyDescriptor(m, k);
    if (!desc || ("get" in desc ? !m.__esModule : desc.writable || desc.configurable)) {
      desc = { enumerable: true, get: function() { return m[k]; } };
    }
    Object.defineProperty(o, k2, desc);
}) : (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    o[k2] = m[k];
}));
var __setModuleDefault = (this && this.__setModuleDefault) || (Object.create ? (function(o, v) {
    Object.defineProperty(o, "default", { enumerable: true, value: v });
}) : function(o, v) {
    o["default"] = v;
});
var __importStar = (this && this.__importStar) || (function () {
    var ownKeys = function(o) {
        ownKeys = Object.getOwnPropertyNames || function (o) {
            var ar = [];
            for (var k in o) if (Object.prototype.hasOwnProperty.call(o, k)) ar[ar.length] = k;
            return ar;
        };
        return ownKeys(o);
    };
    return function (mod) {
        if (mod && mod.__esModule) return mod;
        var result = {};
        if (mod != null) for (var k = ownKeys(mod), i = 0; i < k.length; i++) if (k[i] !== "default") __createBinding(result, mod, k[i]);
        __setModuleDefault(result, mod);
        return result;
    };
})();
Object.defineProperty(exports, "__esModule", { value: true });
exports.importLegacyMetrics = importLegacyMetrics;
exports.exportLegacyMetrics = exportLegacyMetrics;
const crypto = __importStar(require("crypto"));
const fs = __importStar(require("fs"));
const path = __importStar(require("path"));
const lockfile = __importStar(require("proper-lockfile"));
const sqlite_metrics_1 = require("./sqlite-metrics");
const MIGRATION_NAME = 'legacy-metrics-json-v1';
const ERROR_MESSAGE_LIMIT = 500;
const SQLITE_BUSY_RETRIES = 1_200;
const SQLITE_BUSY_DELAY_MS = 25;
const LEGACY_LOCK_STALE_MS = 60_000;
async function importLegacyMetrics(options) {
    requireExplicitPath(options.databasePath, 'databasePath');
    requireExplicitPath(options.metricsFile, 'metricsFile');
    requireExplicitPath(options.metricsLockfile, 'metricsLockfile');
    const nowMs = options.nowMs ?? Date.now;
    const store = await openStoreWithRetry(options.databasePath);
    const failureContext = { startedAtMs: nowMs() };
    try {
        const preparedResult = await prepareMigrationAttempt(store, options, failureContext, nowMs);
        if (preparedResult)
            return preparedResult;
        return await withSqliteBusyRetry(() => store.runImmediateTransaction(async (database) => {
            const previous = readMigrationRow(database);
            if (previous?.status === 'complete' || previous?.status === 'complete_no_source') {
                return completedMigrationResult(previous);
            }
            ensureLockTarget(options.metricsLockfile);
            const release = await lockfile.lock(options.metricsLockfile, {
                stale: LEGACY_LOCK_STALE_MS,
                update: 10_000,
                retries: { retries: 120, minTimeout: 10, maxTimeout: 250, factor: 1.2 },
                realpath: false,
            });
            try {
                if (!fs.existsSync(options.metricsFile)) {
                    throw new Error('Legacy metrics source is unexpectedly missing after a recorded migration attempt.');
                }
                const sourceStat = fs.statSync(options.metricsFile);
                const sourceBuffer = fs.readFileSync(options.metricsFile);
                const sourceSha256 = sha256(sourceBuffer);
                Object.assign(failureContext, {
                    sourceSizeBytes: sourceBuffer.length,
                    sourceMtimeMs: Math.round(sourceStat.mtimeMs),
                    sourceSha256,
                });
                const normalized = parseAndNormalizeLegacyMetrics(sourceBuffer);
                if (countMetricRows(database) !== 0) {
                    throw new Error('Legacy metrics import requires an empty metric_windows table.');
                }
                const backupPath = createVerifiedBackup(options.metricsFile, sourceBuffer, 'pre-sqlite', nowMs());
                failureContext.backupPath = backupPath;
                writeImportingMetadata(database, options, failureContext, normalized);
                insertRows(database, normalized.rows);
                options.testHooks?.afterRowsInserted?.();
                const importedRows = readNormalizedRows(database);
                const importedTotals = sumRows(importedRows);
                const importedDigest = normalizedRowsDigest(importedRows);
                assertImportVerification(normalized, importedRows.length, importedTotals, importedDigest);
                database.prepare(`
          UPDATE metrics_state
          SET legacy_format_version = ?, updated_at_ms = ?,
              minute_retention_ms = ?, hour_retention_ms = ?, day_retention_ms = ?
          WHERE singleton_id = 1
        `).run(normalized.state.version, normalized.state.updatedAtMs, normalized.state.retention.minuteMs, normalized.state.retention.hourMs, normalized.state.retention.dayMs);
                writeCompletedMetadata(database, options, failureContext, normalized, importedRows.length, importedTotals, importedDigest, nowMs());
                return {
                    status: 'complete',
                    backupPath,
                    importedRowCount: importedRows.length,
                };
            }
            finally {
                try {
                    await release();
                }
                catch {
                    // The lock has a stale timeout; preserve the migration's original result.
                }
            }
        }));
    }
    catch (error) {
        if (!isSqliteBusy(error)) {
            await recordImportFailure(store, options, failureContext, error, nowMs);
        }
        throw error;
    }
    finally {
        store.close();
    }
}
function exportLegacyMetrics(options) {
    requireExplicitPath(options.databasePath, 'databasePath');
    requireExplicitPath(options.outputPath, 'outputPath');
    const destinationExists = fs.existsSync(options.outputPath);
    if (destinationExists && !options.replace) {
        throw new Error(`Export destination already exists: ${options.outputPath}`);
    }
    const nowMs = options.nowMs ?? Date.now;
    const store = sqlite_metrics_1.SqliteMetricsStore.open(options.databasePath);
    let temporaryPath;
    let backupPath;
    try {
        const integrity = store.integrityCheck();
        if (integrity !== 'ok')
            throw new Error(`SQLite integrity check failed: ${integrity}`);
        const metrics = store.runReadTransaction(() => store.readMetrics());
        const normalized = normalizeLegacyMetrics(metrics);
        const output = Buffer.from(JSON.stringify(metrics, null, 2));
        if (destinationExists) {
            const existing = fs.readFileSync(options.outputPath);
            backupPath = createVerifiedBackup(options.outputPath, existing, 'pre-export', nowMs());
        }
        temporaryPath = uniqueTemporaryPath(options.outputPath);
        writeDurablyExclusive(temporaryPath, output);
        options.testHooks?.afterTemporaryWrite?.();
        const completed = fs.readFileSync(temporaryPath);
        const completedNormalized = parseAndNormalizeLegacyMetrics(completed);
        if (completed.length !== output.length || sha256(completed) !== sha256(output)) {
            throw new Error('Completed legacy export does not match the generated JSON.');
        }
        if (completedNormalized.rowsSha256 !== normalized.rowsSha256) {
            throw new Error('Completed legacy export does not match the SQLite metric rows.');
        }
        fs.renameSync(temporaryPath, options.outputPath);
        temporaryPath = undefined;
        return {
            status: destinationExists ? 'replaced' : 'created',
            outputPath: options.outputPath,
            backupPath,
            rowCount: normalized.rows.length,
        };
    }
    finally {
        store.close();
        if (temporaryPath) {
            try {
                fs.unlinkSync(temporaryPath);
            }
            catch {
                // Best-effort cleanup after a failed export.
            }
        }
    }
}
function parseAndNormalizeLegacyMetrics(contents) {
    let parsed;
    try {
        parsed = JSON.parse(contents.toString('utf8'));
    }
    catch {
        throw new Error('Invalid legacy metrics JSON.');
    }
    return normalizeLegacyMetrics(parsed);
}
function normalizeLegacyMetrics(input) {
    const root = requireObject(input, 'legacy metrics root');
    if (root.version !== 1)
        throw new Error('Legacy metrics version must be 1.');
    const updatedAtMs = requireNonNegativeInteger(root.updatedAtMs, 'updatedAtMs');
    const retention = requireObject(root.retention, 'retention');
    const state = {
        version: 1,
        updatedAtMs,
        retention: {
            minuteMs: requireNonNegativeInteger(retention.minuteMs, 'retention.minuteMs'),
            hourMs: requireNonNegativeInteger(retention.hourMs, 'retention.hourMs'),
            dayMs: requireNonNegativeInteger(retention.dayMs, 'retention.dayMs'),
        },
        minutes: {},
        hours: {},
        days: {},
    };
    const rowsByIdentity = new Map();
    let sourceEntryCount = 0;
    for (const [property, windowType] of [
        ['minutes', 'minute'],
        ['hours', 'hour'],
        ['days', 'day'],
    ]) {
        const sourceWindows = requireObject(root[property], property);
        const targetWindows = state[property];
        for (const [windowKey, rawCounters] of Object.entries(sourceWindows)) {
            const windowStartMs = parseWindowStart(windowType, windowKey);
            const sourceCounters = requireObject(rawCounters, `${property}.${windowKey}`);
            const targetCounters = {};
            targetWindows[windowKey] = targetCounters;
            for (const [encodedKey, rawCounter] of Object.entries(sourceCounters)) {
                sourceEntryCount += 1;
                const counter = validateCounter(rawCounter, `${property}.${windowKey}.${encodedKey}`);
                validateEncodedCounterKey(encodedKey, counter);
                targetCounters[metricKey(counter)] = counter;
                const row = {
                    windowType,
                    windowStartMs,
                    app: counter.app,
                    profile: counter.profile,
                    bucket: counter.bucket,
                    method: counter.method,
                    provider: counter.provider,
                    count: counter.count,
                    waitedCount: counter.waitedCount,
                    totalWaitMs: counter.totalWaitMs,
                    maxWaitMs: counter.maxWaitMs,
                    rejectedCount: counter.rejectedCount,
                    lastEventMs: counter.lastAtMs,
                };
                const identity = rowIdentity(row);
                const previous = rowsByIdentity.get(identity);
                if (previous)
                    mergeRow(previous, row);
                else
                    rowsByIdentity.set(identity, row);
            }
        }
    }
    const rows = [...rowsByIdentity.values()].sort(compareRows);
    return {
        state,
        rows,
        sourceEntryCount,
        totals: sumRows(rows),
        rowsSha256: normalizedRowsDigest(rows),
    };
}
function validateCounter(input, location) {
    const counter = requireObject(input, location);
    const app = requireString(counter.app, `${location}.app`);
    const profile = requireString(counter.profile, `${location}.profile`);
    const bucket = requireString(counter.bucket, `${location}.bucket`);
    const method = requireString(counter.method, `${location}.method`);
    const provider = counter.provider === undefined ? 'main' : counter.provider;
    if (provider !== 'main' && provider !== 'fallback') {
        throw new Error(`Legacy metrics ${location}.provider must be main or fallback.`);
    }
    return {
        app,
        profile,
        bucket,
        method,
        provider,
        count: requireNonNegativeInteger(counter.count, `${location}.count`),
        waitedCount: requireNonNegativeInteger(counter.waitedCount, `${location}.waitedCount`),
        totalWaitMs: requireNonNegativeInteger(counter.totalWaitMs, `${location}.totalWaitMs`),
        maxWaitMs: requireNonNegativeInteger(counter.maxWaitMs, `${location}.maxWaitMs`),
        rejectedCount: requireNonNegativeInteger(counter.rejectedCount, `${location}.rejectedCount`),
        lastAtMs: requireNonNegativeInteger(counter.lastAtMs, `${location}.lastAtMs`),
    };
}
function validateEncodedCounterKey(encodedKey, counter) {
    const current = metricKey(counter);
    const legacy = [counter.app, counter.profile, counter.bucket, counter.method].map(encodeURIComponent).join('|');
    if (encodedKey !== current && !(counter.provider === 'main' && encodedKey === legacy)) {
        throw new Error(`Legacy metrics counter key does not match its labels: ${encodedKey}`);
    }
}
function parseWindowStart(windowType, key) {
    const pattern = windowType === 'minute'
        ? /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$/
        : windowType === 'hour'
            ? /^\d{4}-\d{2}-\d{2}T\d{2}$/
            : /^\d{4}-\d{2}-\d{2}$/;
    if (!pattern.test(key))
        throw new Error(`Invalid legacy metrics ${windowType} window: ${key}`);
    const suffix = windowType === 'minute' ? ':00.000Z' : windowType === 'hour' ? ':00:00.000Z' : 'T00:00:00.000Z';
    const value = Date.parse(`${key}${suffix}`);
    if (!Number.isSafeInteger(value) || formatWindowKey(windowType, value) !== key) {
        throw new Error(`Invalid legacy metrics ${windowType} window: ${key}`);
    }
    return value;
}
function insertRows(database, rows) {
    const statement = database.prepare(`
    INSERT INTO metric_windows (
      window_type, window_start_ms, app, profile, bucket, method, provider,
      count, waited_count, total_wait_ms, max_wait_ms, rejected_count, last_event_ms
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `);
    for (const row of rows) {
        statement.run(row.windowType, row.windowStartMs, row.app, row.profile, row.bucket, row.method, row.provider, row.count, row.waitedCount, row.totalWaitMs, row.maxWaitMs, row.rejectedCount, row.lastEventMs);
    }
}
function readNormalizedRows(database) {
    const rows = database.prepare(`
    SELECT window_type, window_start_ms, app, profile, bucket, method, provider,
           count, waited_count, total_wait_ms, max_wait_ms, rejected_count, last_event_ms
    FROM metric_windows
    ORDER BY window_type, window_start_ms, app, profile, bucket, method, provider
  `).all();
    return rows.map((row) => ({
        windowType: row.window_type,
        windowStartMs: Number(row.window_start_ms),
        app: String(row.app),
        profile: String(row.profile),
        bucket: String(row.bucket),
        method: String(row.method),
        provider: row.provider,
        count: Number(row.count),
        waitedCount: Number(row.waited_count),
        totalWaitMs: Number(row.total_wait_ms),
        maxWaitMs: Number(row.max_wait_ms),
        rejectedCount: Number(row.rejected_count),
        lastEventMs: Number(row.last_event_ms),
    })).sort(compareRows);
}
function writeImportingMetadata(database, options, context, normalized) {
    database.prepare(`
    INSERT INTO legacy_metrics_migration (
      migration_name, status, source_path, source_size_bytes, source_mtime_ms, source_sha256,
      backup_path, started_at_ms, importer_id, source_entry_count, expected_distinct_row_count,
      source_count, source_waited_count, source_total_wait_ms, source_rejected_count,
      source_rows_sha256
    ) VALUES (?, 'importing', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(migration_name) DO UPDATE SET
      status = 'importing', source_path = excluded.source_path,
      source_size_bytes = excluded.source_size_bytes, source_mtime_ms = excluded.source_mtime_ms,
      source_sha256 = excluded.source_sha256, backup_path = excluded.backup_path,
      started_at_ms = excluded.started_at_ms, completed_at_ms = NULL,
      importer_id = excluded.importer_id, source_entry_count = excluded.source_entry_count,
      expected_distinct_row_count = excluded.expected_distinct_row_count,
      source_count = excluded.source_count, source_waited_count = excluded.source_waited_count,
      source_total_wait_ms = excluded.source_total_wait_ms, source_rejected_count = excluded.source_rejected_count,
      source_rows_sha256 = excluded.source_rows_sha256,
      imported_row_count = NULL, imported_count = NULL, imported_waited_count = NULL,
      imported_total_wait_ms = NULL, imported_rejected_count = NULL, imported_rows_sha256 = NULL,
      last_error_code = NULL, last_error_message = NULL
  `).run(MIGRATION_NAME, options.metricsFile, context.sourceSizeBytes ?? null, context.sourceMtimeMs ?? null, context.sourceSha256 ?? null, context.backupPath ?? null, context.startedAtMs, importerId(), normalized.sourceEntryCount, normalized.rows.length, normalized.totals.count, normalized.totals.waitedCount, normalized.totals.totalWaitMs, normalized.totals.rejectedCount, normalized.rowsSha256);
}
function writeCompletedMetadata(database, options, context, normalized, importedRowCount, importedTotals, importedDigest, completedAtMs) {
    database.prepare(`
    UPDATE legacy_metrics_migration SET
      status = 'complete', source_path = ?, source_size_bytes = ?, source_mtime_ms = ?,
      source_sha256 = ?, backup_path = ?, completed_at_ms = ?,
      imported_row_count = ?, imported_count = ?, imported_waited_count = ?,
      imported_total_wait_ms = ?, imported_rejected_count = ?, imported_rows_sha256 = ?,
      last_error_code = NULL, last_error_message = NULL
    WHERE migration_name = ?
  `).run(options.metricsFile, context.sourceSizeBytes ?? null, context.sourceMtimeMs ?? null, context.sourceSha256 ?? null, context.backupPath ?? null, completedAtMs, importedRowCount, importedTotals.count, importedTotals.waitedCount, importedTotals.totalWaitMs, importedTotals.rejectedCount, importedDigest, MIGRATION_NAME);
    if (normalized.rowsSha256 !== importedDigest)
        throw new Error('Imported row digest changed before completion.');
}
async function prepareMigrationAttempt(store, options, context, nowMs) {
    return withSqliteBusyRetry(() => store.runImmediateTransaction(async (database) => {
        const previous = readMigrationRow(database);
        if (previous?.status === 'complete' || previous?.status === 'complete_no_source') {
            return completedMigrationResult(previous);
        }
        ensureLockTarget(options.metricsLockfile);
        const release = await lockfile.lock(options.metricsLockfile, {
            stale: LEGACY_LOCK_STALE_MS,
            update: 10_000,
            retries: { retries: 120, minTimeout: 10, maxTimeout: 250, factor: 1.2 },
            realpath: false,
        });
        try {
            if (!fs.existsSync(options.metricsFile)) {
                if (previous) {
                    throw new Error('Legacy metrics source is unexpectedly missing after a recorded migration attempt.');
                }
                database.prepare(`
          INSERT INTO legacy_metrics_migration (
            migration_name, status, source_path, started_at_ms, completed_at_ms,
            importer_id, source_entry_count, expected_distinct_row_count, imported_row_count
          ) VALUES (?, 'complete_no_source', ?, ?, ?, ?, 0, 0, 0)
        `).run(MIGRATION_NAME, options.metricsFile, context.startedAtMs, nowMs(), importerId());
                return { status: 'complete_no_source', importedRowCount: 0 };
            }
            database.prepare(`
        INSERT INTO legacy_metrics_migration (
          migration_name, status, source_path, started_at_ms, importer_id
        ) VALUES (?, 'pending', ?, ?, ?)
        ON CONFLICT(migration_name) DO UPDATE SET
          status = 'pending', source_path = excluded.source_path,
          started_at_ms = excluded.started_at_ms, completed_at_ms = NULL,
          importer_id = excluded.importer_id,
          last_error_code = NULL, last_error_message = NULL
        WHERE legacy_metrics_migration.status NOT IN ('complete', 'complete_no_source')
      `).run(MIGRATION_NAME, options.metricsFile, context.startedAtMs, importerId());
            return undefined;
        }
        finally {
            try {
                await release();
            }
            catch {
                // The stale timeout permits recovery if releasing the legacy lock fails.
            }
        }
    }));
}
function completedMigrationResult(row) {
    return {
        status: 'already_complete',
        backupPath: row.backup_path ?? undefined,
        importedRowCount: Number(row.imported_row_count ?? 0),
    };
}
async function recordImportFailure(store, options, context, error, nowMs) {
    try {
        await withSqliteBusyRetry(() => store.runImmediateTransaction((database) => {
            database.prepare(`
        INSERT INTO legacy_metrics_migration (
          migration_name, status, source_path, source_size_bytes, source_mtime_ms,
          source_sha256, backup_path, started_at_ms, completed_at_ms, importer_id,
          last_error_code, last_error_message
        ) VALUES (?, 'failed', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(migration_name) DO UPDATE SET
          status = 'failed', source_path = excluded.source_path,
          source_size_bytes = COALESCE(excluded.source_size_bytes, legacy_metrics_migration.source_size_bytes),
          source_mtime_ms = COALESCE(excluded.source_mtime_ms, legacy_metrics_migration.source_mtime_ms),
          source_sha256 = COALESCE(excluded.source_sha256, legacy_metrics_migration.source_sha256),
          backup_path = COALESCE(excluded.backup_path, legacy_metrics_migration.backup_path),
          completed_at_ms = excluded.completed_at_ms, importer_id = excluded.importer_id,
          last_error_code = excluded.last_error_code, last_error_message = excluded.last_error_message
        WHERE legacy_metrics_migration.status NOT IN ('complete', 'complete_no_source')
      `).run(MIGRATION_NAME, options.metricsFile, context.sourceSizeBytes ?? null, context.sourceMtimeMs ?? null, context.sourceSha256 ?? null, context.backupPath ?? null, context.startedAtMs, nowMs(), importerId(), errorCode(error), sanitizeError(error));
        }));
    }
    catch {
        // The original import failure is authoritative when failure metadata cannot be persisted.
    }
}
function assertImportVerification(source, rowCount, totals, digest) {
    if (rowCount !== source.rows.length)
        throw new Error('Legacy metrics imported row count verification failed.');
    if (JSON.stringify(totals) !== JSON.stringify(source.totals)) {
        throw new Error('Legacy metrics imported counter totals verification failed.');
    }
    if (digest !== source.rowsSha256)
        throw new Error('Legacy metrics imported row digest verification failed.');
}
function readMigrationRow(database) {
    return database.prepare(`
    SELECT status, backup_path, imported_row_count
    FROM legacy_metrics_migration WHERE migration_name = ?
  `).get(MIGRATION_NAME);
}
function countMetricRows(database) {
    const row = database.prepare('SELECT COUNT(*) AS count FROM metric_windows').get();
    return Number(row.count);
}
function sumRows(rows) {
    return rows.reduce((totals, row) => ({
        count: totals.count + row.count,
        waitedCount: totals.waitedCount + row.waitedCount,
        totalWaitMs: totals.totalWaitMs + row.totalWaitMs,
        rejectedCount: totals.rejectedCount + row.rejectedCount,
    }), { count: 0, waitedCount: 0, totalWaitMs: 0, rejectedCount: 0 });
}
function normalizedRowsDigest(rows) {
    const normalized = [...rows].sort(compareRows).map((row) => [
        row.windowType, row.windowStartMs, row.app, row.profile, row.bucket, row.method, row.provider,
        row.count, row.waitedCount, row.totalWaitMs, row.maxWaitMs, row.rejectedCount, row.lastEventMs,
    ]);
    return sha256(Buffer.from(JSON.stringify(normalized)));
}
function rowIdentity(row) {
    return JSON.stringify([
        row.windowType, row.windowStartMs, row.app, row.profile, row.bucket, row.method, row.provider,
    ]);
}
function mergeRow(target, source) {
    target.count += source.count;
    target.waitedCount += source.waitedCount;
    target.totalWaitMs += source.totalWaitMs;
    target.maxWaitMs = Math.max(target.maxWaitMs, source.maxWaitMs);
    target.rejectedCount += source.rejectedCount;
    target.lastEventMs = Math.max(target.lastEventMs, source.lastEventMs);
}
function compareRows(left, right) {
    const leftIdentity = rowIdentity(left);
    const rightIdentity = rowIdentity(right);
    return leftIdentity < rightIdentity ? -1 : leftIdentity > rightIdentity ? 1 : 0;
}
function metricKey(counter) {
    return [counter.app, counter.profile, counter.bucket, counter.method, counter.provider]
        .map(encodeURIComponent)
        .join('|');
}
function formatWindowKey(windowType, startMs) {
    const iso = new Date(startMs).toISOString();
    if (windowType === 'minute')
        return iso.slice(0, 16);
    if (windowType === 'hour')
        return iso.slice(0, 13);
    return iso.slice(0, 10);
}
function requireObject(value, location) {
    if (!value || typeof value !== 'object' || Array.isArray(value)) {
        throw new Error(`Legacy metrics ${location} must be an object.`);
    }
    return value;
}
function requireString(value, location) {
    if (typeof value !== 'string' || value.length === 0) {
        throw new Error(`Legacy metrics ${location} must be a non-empty string.`);
    }
    return value;
}
function requireNonNegativeInteger(value, location) {
    if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
        throw new Error(`Legacy metrics ${location} must be a non-negative safe integer.`);
    }
    return value;
}
function createVerifiedBackup(sourcePath, contents, tag, timestampMs) {
    for (let offsetSeconds = 0; offsetSeconds < 60; offsetSeconds += 1) {
        const stamp = compactUtcTimestamp(timestampMs + offsetSeconds * 1_000);
        const candidate = `${sourcePath}.${tag}-${stamp}.bak`;
        if (fs.existsSync(candidate))
            continue;
        try {
            writeDurablyExclusive(candidate, contents);
            const backup = fs.readFileSync(candidate);
            if (backup.length !== contents.length || sha256(backup) !== sha256(contents)) {
                throw new Error(`Backup verification failed: ${candidate}`);
            }
            return candidate;
        }
        catch (error) {
            try {
                fs.unlinkSync(candidate);
            }
            catch {
                // Keep the original backup failure.
            }
            throw error;
        }
    }
    throw new Error(`Unable to allocate a unique timestamped backup for ${path.basename(sourcePath)}.`);
}
function writeDurablyExclusive(file, contents) {
    const descriptor = fs.openSync(file, 'wx');
    try {
        fs.writeFileSync(descriptor, contents);
        fs.fsyncSync(descriptor);
    }
    finally {
        fs.closeSync(descriptor);
    }
}
function uniqueTemporaryPath(destination) {
    const random = crypto.randomBytes(8).toString('hex');
    return path.join(path.dirname(destination), `.${path.basename(destination)}.tmp.${process.pid}.${random}`);
}
function compactUtcTimestamp(timestampMs) {
    return new Date(timestampMs).toISOString().replace(/[-:]/g, '').replace('T', '-').slice(0, 15);
}
function sha256(contents) {
    return crypto.createHash('sha256').update(contents).digest('hex');
}
function ensureLockTarget(lockPath) {
    if (!fs.existsSync(lockPath))
        fs.writeFileSync(lockPath, '', { flag: 'wx' });
}
function requireExplicitPath(value, name) {
    if (!value || !String(value).trim())
        throw new Error(`An explicit ${name} is required.`);
}
function importerId() {
    return `${process.pid}:${crypto.randomUUID()}`;
}
function errorCode(error) {
    const message = error instanceof Error ? error.message : String(error);
    if (/unexpectedly missing/i.test(message))
        return 'UNEXPECTED_MISSING_SOURCE';
    if (/legacy metrics/i.test(message))
        return 'INVALID_LEGACY_METRICS';
    return 'IMPORT_FAILED';
}
function sanitizeError(error) {
    const message = error instanceof Error ? error.message : String(error);
    return message.replace(/[\x00-\x1f\x7f]+/g, ' ').trim().slice(0, ERROR_MESSAGE_LIMIT);
}
function isSqliteBusy(error) {
    const code = error && typeof error === 'object' && 'code' in error ? String(error.code) : '';
    const message = error instanceof Error ? error.message : String(error);
    return code.includes('SQLITE_BUSY') || /database is (locked|busy)/i.test(message);
}
async function openStoreWithRetry(databasePath) {
    let lastError;
    for (let attempt = 0; attempt <= SQLITE_BUSY_RETRIES; attempt += 1) {
        try {
            return sqlite_metrics_1.SqliteMetricsStore.open(databasePath);
        }
        catch (error) {
            lastError = error;
            if (!isSqliteBusy(error) || attempt === SQLITE_BUSY_RETRIES)
                throw error;
            await delay(SQLITE_BUSY_DELAY_MS);
        }
    }
    throw lastError;
}
async function withSqliteBusyRetry(operation) {
    let lastError;
    for (let attempt = 0; attempt <= SQLITE_BUSY_RETRIES; attempt += 1) {
        try {
            return await operation();
        }
        catch (error) {
            lastError = error;
            if (!isSqliteBusy(error) || attempt === SQLITE_BUSY_RETRIES)
                throw error;
            await delay(SQLITE_BUSY_DELAY_MS);
        }
    }
    throw lastError;
}
function delay(milliseconds) {
    return new Promise((resolve) => setTimeout(resolve, milliseconds));
}
//# sourceMappingURL=sqlite-migration.js.map