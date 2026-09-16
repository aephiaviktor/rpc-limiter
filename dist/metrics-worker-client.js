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
exports.MetricsWorkerClient = exports.METRICS_BATCH_SIZE = exports.METRICS_QUEUE_CAPACITY = void 0;
const path = __importStar(require("path"));
const worker_threads_1 = require("worker_threads");
exports.METRICS_QUEUE_CAPACITY = 256;
exports.METRICS_BATCH_SIZE = 32;
const RESTART_DELAY_MS = 100;
const DIAGNOSTIC_THROTTLE_MS = 60_000;
const ERROR_LIMIT = 400;
class MetricsWorkerClient {
    options;
    worker;
    queue = [];
    inFlight;
    accepting = true;
    ready = false;
    disabled = false;
    closing = false;
    restartCount = 0;
    nextBatchId = 1;
    dropped = 0;
    pendingDropped = 0;
    persistedDropped = 0;
    batchesSent = 0;
    maximumBatchSize = 0;
    maximumInFlightBatches = 0;
    workerThreadId;
    closePromise;
    resolveClose;
    closeTimer;
    lastDiagnosticMs = 0;
    intentionalTermination = false;
    flushWaiters = [];
    constructor(options) {
        this.options = options;
        requirePath(options.databasePath, 'databasePath');
        requirePath(options.metricsFile, 'metricsFile');
        requirePath(options.metricsLockfile, 'metricsLockfile');
        this.startWorker();
    }
    record(sample, atMs = Date.now()) {
        if (!this.accepting || this.disabled) {
            this.accountDropped(1);
            return false;
        }
        if (this.outstandingCount() >= exports.METRICS_QUEUE_CAPACITY) {
            this.accountDropped(1);
            return false;
        }
        this.queue.push({ sample, atMs });
        this.dispatch();
        return true;
    }
    getStats() {
        return {
            queued: this.queue.length,
            inFlight: this.inFlight?.samples.length ?? 0,
            dropped: this.dropped,
            persistedDropped: this.persistedDropped,
            batchesSent: this.batchesSent,
            maximumBatchSize: this.maximumBatchSize,
            maximumInFlightBatches: this.maximumInFlightBatches,
            restarts: this.restartCount,
            disabled: this.disabled,
            ready: this.ready,
            workerThreadId: this.workerThreadId,
        };
    }
    flush(deadlineAtMs) {
        if (this.outstandingCount() === 0)
            return Promise.resolve(!this.disabled);
        if (this.disabled)
            return Promise.resolve(false);
        return new Promise((resolve) => {
            const waiter = {
                resolve,
                timer: setTimeout(() => this.finishFlush(waiter, false), Math.max(0, deadlineAtMs - Date.now())),
            };
            this.flushWaiters.push(waiter);
            this.dispatch();
        });
    }
    close(deadlineAtMs) {
        if (this.closePromise)
            return this.closePromise;
        this.accepting = false;
        this.closing = true;
        this.closePromise = new Promise((resolve) => { this.resolveClose = resolve; });
        const remainingMs = Math.max(0, deadlineAtMs - Date.now());
        this.closeTimer = setTimeout(() => void this.forceTerminate(), remainingMs);
        this.dispatch();
        this.requestWorkerCloseIfDrained();
        if (!this.worker && this.disabled)
            this.finishClose();
        return this.closePromise;
    }
    startWorker() {
        const data = {
            paths: {
                databasePath: this.options.databasePath,
                metricsFile: this.options.metricsFile,
                metricsLockfile: this.options.metricsLockfile,
            },
            ...this.options.workerData,
        };
        this.intentionalTermination = false;
        this.ready = false;
        let worker;
        try {
            worker = this.options.workerFactory
                ? this.options.workerFactory(data)
                : new worker_threads_1.Worker(this.options.workerScript ?? path.join(__dirname, 'metrics-worker.js'), { workerData: data });
        }
        catch (error) {
            this.diagnostic(`Metrics worker failed to start: ${sanitize(error)}`);
            if (this.restartCount < 1 && !this.closing) {
                this.restartCount += 1;
                setTimeout(() => { if (!this.closing)
                    this.startWorker(); }, this.options.restartDelayMs ?? RESTART_DELAY_MS);
            }
            else {
                this.disable();
            }
            return;
        }
        this.worker = worker;
        worker.unref();
        worker.on('message', (message) => this.handleMessage(worker, message));
        worker.on('error', (error) => this.diagnostic(`Metrics worker error: ${sanitize(error)}`));
        worker.on('exit', (code) => this.handleExit(worker, code));
    }
    handleMessage(worker, message) {
        if (worker !== this.worker)
            return;
        if (message.type === 'ready') {
            this.ready = true;
            this.workerThreadId = message.threadId;
            this.dispatch();
            this.requestWorkerCloseIfDrained();
            return;
        }
        if (message.type === 'diagnostic') {
            this.diagnostic(`${message.code}: ${message.message}`);
            return;
        }
        if (message.type === 'fatal') {
            this.diagnostic(`${message.code}: ${message.message}`);
            return;
        }
        if (message.type === 'batch-ack') {
            if (!this.inFlight || message.id !== this.inFlight.id)
                return;
            const batch = this.inFlight;
            this.inFlight = undefined;
            if (message.written === batch.samples.length) {
                const persisted = Math.min(batch.droppedSnapshot, message.persistedDropped);
                this.pendingDropped -= persisted;
                this.persistedDropped += persisted;
            }
            if (message.dropped > 0)
                this.accountDropped(message.dropped);
            this.dispatch();
            this.settleFlushWaiters();
            this.requestWorkerCloseIfDrained();
            return;
        }
        if (message.type === 'closed') {
            this.intentionalTermination = true;
            void worker.terminate().finally(() => this.finishClose());
        }
    }
    handleExit(worker, code) {
        if (worker !== this.worker)
            return;
        this.worker = undefined;
        this.ready = false;
        if (this.intentionalTermination || this.closing && this.outstandingCount() === 0) {
            this.finishClose();
            return;
        }
        if (this.inFlight) {
            this.accountDropped(this.inFlight.samples.length);
            this.inFlight = undefined;
        }
        this.diagnostic(`Metrics worker exited unexpectedly with code ${code}.`);
        if (this.restartCount < 1 && !this.closing) {
            this.restartCount += 1;
            setTimeout(() => { if (!this.closing)
                this.startWorker(); }, this.options.restartDelayMs ?? RESTART_DELAY_MS);
            return;
        }
        this.disable();
    }
    dispatch() {
        if (!this.ready || !this.worker || this.inFlight || this.disabled)
            return;
        if (this.queue.length === 0) {
            this.settleFlushWaiters();
            this.requestWorkerCloseIfDrained();
            return;
        }
        const samples = this.queue.splice(0, exports.METRICS_BATCH_SIZE);
        const batch = {
            id: this.nextBatchId++,
            samples,
            droppedSnapshot: this.pendingDropped,
        };
        this.inFlight = batch;
        this.batchesSent += 1;
        this.maximumBatchSize = Math.max(this.maximumBatchSize, samples.length);
        this.maximumInFlightBatches = Math.max(this.maximumInFlightBatches, 1);
        const request = {
            type: 'batch',
            id: batch.id,
            samples,
            droppedSampleCount: batch.droppedSnapshot,
            lastDropMs: batch.droppedSnapshot > 0 ? Date.now() : undefined,
        };
        this.worker.postMessage(request);
    }
    requestWorkerCloseIfDrained() {
        if (!this.closing || !this.worker || this.inFlight || this.queue.length > 0)
            return;
        this.worker.postMessage({ type: 'close' });
    }
    outstandingCount() {
        return this.queue.length + (this.inFlight?.samples.length ?? 0);
    }
    accountDropped(count) {
        this.dropped += count;
        this.pendingDropped += count;
    }
    disable() {
        if (this.disabled)
            return;
        this.disabled = true;
        this.accepting = false;
        if (this.queue.length > 0) {
            this.accountDropped(this.queue.length);
            this.queue.length = 0;
        }
        this.diagnostic('Metrics disabled after the worker failed twice.');
        this.settleFlushWaiters();
        if (this.closing)
            this.finishClose();
    }
    async forceTerminate() {
        this.intentionalTermination = true;
        if (this.inFlight) {
            this.accountDropped(this.inFlight.samples.length);
            this.inFlight = undefined;
        }
        if (this.queue.length > 0) {
            this.accountDropped(this.queue.length);
            this.queue.length = 0;
        }
        const worker = this.worker;
        this.worker = undefined;
        if (worker)
            await worker.terminate();
        this.finishClose();
    }
    finishClose() {
        if (this.closeTimer)
            clearTimeout(this.closeTimer);
        this.closeTimer = undefined;
        const resolve = this.resolveClose;
        this.resolveClose = undefined;
        resolve?.();
    }
    settleFlushWaiters() {
        if (this.outstandingCount() !== 0 && !this.disabled)
            return;
        for (const waiter of [...this.flushWaiters])
            this.finishFlush(waiter, !this.disabled);
    }
    finishFlush(waiter, flushed) {
        const index = this.flushWaiters.indexOf(waiter);
        if (index < 0)
            return;
        this.flushWaiters.splice(index, 1);
        clearTimeout(waiter.timer);
        waiter.resolve(flushed);
    }
    diagnostic(message) {
        const now = Date.now();
        if (now - this.lastDiagnosticMs < DIAGNOSTIC_THROTTLE_MS)
            return;
        this.lastDiagnosticMs = now;
        this.options.onDiagnostic?.(sanitize(message));
    }
}
exports.MetricsWorkerClient = MetricsWorkerClient;
function requirePath(value, name) {
    if (!String(value ?? '').trim())
        throw new Error(`An explicit metrics worker ${name} is required.`);
}
function sanitize(value) {
    const message = value instanceof Error ? value.message : String(value);
    return message.replace(/[\x00-\x1f\x7f]+/g, ' ').trim().slice(0, ERROR_LIMIT);
}
//# sourceMappingURL=metrics-worker-client.js.map