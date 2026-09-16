"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.runMetricsWorker = runMetricsWorker;
const worker_threads_1 = require("worker_threads");
const sqlite_migration_1 = require("./sqlite-migration");
const sqlite_metrics_1 = require("./sqlite-metrics");
const MAX_BATCH_SIZE = 32;
const MAX_ATTEMPTS = 3;
const ERROR_LIMIT = 400;
const DIAGNOSTIC_THROTTLE_MS = 60_000;
async function runMetricsWorker(port, data) {
    validatePaths(data);
    let store;
    let lastDiagnosticMs = 0;
    const failures = [...(data.testOptions?.batchFailureCodes ?? [])];
    const send = (message) => port.postMessage(message);
    const diagnostic = (code, error) => {
        const now = Date.now();
        if (now - lastDiagnosticMs < DIAGNOSTIC_THROTTLE_MS)
            return;
        lastDiagnosticMs = now;
        send({ type: 'diagnostic', code, message: sanitizeError(error) });
    };
    try {
        if (data.testOptions?.crashOnInitialize)
            process.exit(71);
        if (data.testOptions?.initializationDelayMs)
            await delay(data.testOptions.initializationDelayMs);
        const migration = await (0, sqlite_migration_1.importLegacyMetrics)(data.paths);
        store = sqlite_metrics_1.SqliteMetricsStore.open(data.paths.databasePath);
        send({ type: 'ready', threadId: worker_threads_1.threadId, migrationStatus: migration.status });
    }
    catch (error) {
        send({ type: 'fatal', code: errorCode(error), message: sanitizeError(error) });
        store?.close();
        port.close();
        return;
    }
    port.on('message', async (request) => {
        if (request.type === 'close') {
            if (data.testOptions?.hangOnClose)
                return;
            store?.close();
            send({ type: 'closed' });
            port.close();
            return;
        }
        if (request.type !== 'batch')
            return;
        if (request.samples.length > MAX_BATCH_SIZE) {
            send({ type: 'fatal', code: 'BATCH_TOO_LARGE', message: `Metric batch exceeds ${MAX_BATCH_SIZE} samples.` });
            return;
        }
        if (data.testOptions?.crashOnBatch)
            process.exit(72);
        let attempts = 0;
        try {
            const result = await retryBusy(() => {
                const injectedCode = failures.shift();
                if (injectedCode)
                    throw sqliteTestError(injectedCode);
                store.recordBatch(request.samples, request.droppedSampleCount, request.lastDropMs);
            });
            attempts = result.attempts;
        }
        catch (error) {
            attempts = attemptCount(error);
            diagnostic(isRetryableBusy(error) ? 'SQLITE_BUSY_EXHAUSTED' : 'METRICS_BATCH_FAILED', error);
            send({
                type: 'batch-ack', id: request.id, written: 0, dropped: request.samples.length,
                persistedDropped: 0, attempts,
            });
            return;
        }
        let maintenance;
        try {
            const result = await retryBusy(() => {
                if (data.testOptions?.maintenanceFailureCode)
                    throw sqliteTestError(data.testOptions.maintenanceFailureCode);
                return store.runDueMaintenance(data.testOptions?.maintenanceNowMs ?? Date.now());
            });
            maintenance = {
                pruned: result.value.pruned,
                checkpointed: result.value.checkpointed,
                quickChecked: result.value.quickChecked,
            };
        }
        catch (error) {
            diagnostic('METRICS_MAINTENANCE_FAILED', error);
        }
        send({
            type: 'batch-ack', id: request.id, written: request.samples.length, dropped: 0,
            persistedDropped: request.droppedSampleCount, attempts, maintenance,
        });
    });
}
function validatePaths(data) {
    for (const [name, value] of Object.entries(data.paths ?? {})) {
        if (!String(value ?? '').trim())
            throw new Error(`An explicit metrics worker ${name} is required.`);
    }
    if (!data.paths?.databasePath || !data.paths.metricsFile || !data.paths.metricsLockfile) {
        throw new Error('Explicit database, legacy metrics, and legacy lock paths are required.');
    }
}
async function retryBusy(operation) {
    for (let attempts = 1; attempts <= MAX_ATTEMPTS; attempts += 1) {
        try {
            return { value: operation(), attempts };
        }
        catch (error) {
            if (!isRetryableBusy(error) || attempts === MAX_ATTEMPTS) {
                if (error && typeof error === 'object')
                    Object.assign(error, { metricsAttempts: attempts });
                throw error;
            }
            await delay(retryDelayMs(attempts));
        }
    }
    throw new Error('Unreachable metrics retry state.');
}
function attemptCount(error) {
    return error && typeof error === 'object' && 'metricsAttempts' in error
        ? Number(error.metricsAttempts)
        : 1;
}
function isRetryableBusy(error) {
    const code = error && typeof error === 'object' && 'code' in error ? String(error.code) : '';
    return code === 'SQLITE_BUSY' || code === 'SQLITE_LOCKED';
}
function sqliteTestError(code) {
    return Object.assign(new Error(`Injected ${code}`), { code });
}
function retryDelayMs(attempt) {
    return 10 * attempt + Math.floor(Math.random() * 11);
}
function sanitizeError(error) {
    const message = error instanceof Error ? error.message : String(error);
    return message.replace(/[\x00-\x1f\x7f]+/g, ' ').trim().slice(0, ERROR_LIMIT);
}
function errorCode(error) {
    const code = error && typeof error === 'object' && 'code' in error ? String(error.code) : '';
    return code || 'METRICS_WORKER_INITIALIZATION_FAILED';
}
function delay(milliseconds) {
    return new Promise((resolve) => setTimeout(resolve, milliseconds));
}
//# sourceMappingURL=metrics-worker-runtime.js.map