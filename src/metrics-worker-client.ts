import * as path from 'path';
import { Worker } from 'worker_threads';
import type { RpcMetricSample } from './metrics';
import type {
  MetricsWorkerData,
  MetricsWorkerPaths,
  MetricsWorkerRequest,
  MetricsWorkerResponse,
  QueuedMetricSample,
} from './metrics-worker-protocol';

export const METRICS_QUEUE_CAPACITY = 256;
export const METRICS_BATCH_SIZE = 32;
const RESTART_DELAY_MS = 100;
const DIAGNOSTIC_THROTTLE_MS = 60_000;
const ERROR_LIMIT = 400;

export type MetricsWorkerFactory = (data: MetricsWorkerData) => Worker;

export interface MetricsWorkerClientOptions extends MetricsWorkerPaths {
  workerFactory?: MetricsWorkerFactory;
  workerScript?: string;
  workerData?: Omit<MetricsWorkerData, 'paths'>;
  restartDelayMs?: number;
  onDiagnostic?: (message: string) => void;
}

export interface MetricsWorkerClientStats {
  queued: number;
  inFlight: number;
  dropped: number;
  persistedDropped: number;
  batchesSent: number;
  maximumBatchSize: number;
  maximumInFlightBatches: number;
  restarts: number;
  disabled: boolean;
  ready: boolean;
  workerThreadId?: number;
}

interface InFlightBatch {
  id: number;
  samples: QueuedMetricSample[];
  droppedSnapshot: number;
}

interface FlushWaiter {
  resolve: (flushed: boolean) => void;
  timer: NodeJS.Timeout;
}

export class MetricsWorkerClient {
  private worker?: Worker;
  private readonly queue: QueuedMetricSample[] = [];
  private inFlight?: InFlightBatch;
  private accepting = true;
  private ready = false;
  private disabled = false;
  private closing = false;
  private restartCount = 0;
  private nextBatchId = 1;
  private dropped = 0;
  private pendingDropped = 0;
  private persistedDropped = 0;
  private batchesSent = 0;
  private maximumBatchSize = 0;
  private maximumInFlightBatches = 0;
  private workerThreadId?: number;
  private closePromise?: Promise<void>;
  private resolveClose?: () => void;
  private closeTimer?: NodeJS.Timeout;
  private lastDiagnosticMs = 0;
  private intentionalTermination = false;
  private readonly flushWaiters: FlushWaiter[] = [];

  constructor(private readonly options: MetricsWorkerClientOptions) {
    requirePath(options.databasePath, 'databasePath');
    requirePath(options.metricsFile, 'metricsFile');
    requirePath(options.metricsLockfile, 'metricsLockfile');
    this.startWorker();
  }

  record(sample: RpcMetricSample, atMs: number = Date.now()): boolean {
    if (!this.accepting || this.disabled) {
      this.accountDropped(1);
      return false;
    }
    if (this.outstandingCount() >= METRICS_QUEUE_CAPACITY) {
      this.accountDropped(1);
      return false;
    }
    this.queue.push({ sample, atMs });
    this.dispatch();
    return true;
  }

  getStats(): MetricsWorkerClientStats {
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

  flush(deadlineAtMs: number): Promise<boolean> {
    if (this.outstandingCount() === 0) return Promise.resolve(!this.disabled);
    if (this.disabled) return Promise.resolve(false);
    return new Promise((resolve) => {
      const waiter: FlushWaiter = {
        resolve,
        timer: setTimeout(() => this.finishFlush(waiter, false), Math.max(0, deadlineAtMs - Date.now())),
      };
      this.flushWaiters.push(waiter);
      this.dispatch();
    });
  }

  close(deadlineAtMs: number): Promise<void> {
    if (this.closePromise) return this.closePromise;
    this.accepting = false;
    this.closing = true;
    this.closePromise = new Promise((resolve) => { this.resolveClose = resolve; });
    const remainingMs = Math.max(0, deadlineAtMs - Date.now());
    this.closeTimer = setTimeout(() => void this.forceTerminate(), remainingMs);
    this.dispatch();
    this.requestWorkerCloseIfDrained();
    if (!this.worker && this.disabled) this.finishClose();
    return this.closePromise;
  }

  private startWorker(): void {
    const data: MetricsWorkerData = {
      paths: {
        databasePath: this.options.databasePath,
        metricsFile: this.options.metricsFile,
        metricsLockfile: this.options.metricsLockfile,
      },
      ...this.options.workerData,
    };
    this.intentionalTermination = false;
    this.ready = false;
    let worker: Worker;
    try {
      worker = this.options.workerFactory
        ? this.options.workerFactory(data)
        : new Worker(this.options.workerScript ?? path.join(__dirname, 'metrics-worker.js'), { workerData: data });
    } catch (error) {
      this.diagnostic(`Metrics worker failed to start: ${sanitize(error)}`);
      if (this.restartCount < 1 && !this.closing) {
        this.restartCount += 1;
        setTimeout(() => { if (!this.closing) this.startWorker(); }, this.options.restartDelayMs ?? RESTART_DELAY_MS);
      } else {
        this.disable();
      }
      return;
    }
    this.worker = worker;
    worker.unref();
    worker.on('message', (message: MetricsWorkerResponse) => this.handleMessage(worker, message));
    worker.on('error', (error) => this.diagnostic(`Metrics worker error: ${sanitize(error)}`));
    worker.on('exit', (code) => this.handleExit(worker, code));
  }

  private handleMessage(worker: Worker, message: MetricsWorkerResponse): void {
    if (worker !== this.worker) return;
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
      if (!this.inFlight || message.id !== this.inFlight.id) return;
      const batch = this.inFlight;
      this.inFlight = undefined;
      if (message.written === batch.samples.length) {
        const persisted = Math.min(batch.droppedSnapshot, message.persistedDropped);
        this.pendingDropped -= persisted;
        this.persistedDropped += persisted;
      }
      if (message.dropped > 0) this.accountDropped(message.dropped);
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

  private handleExit(worker: Worker, code: number): void {
    if (worker !== this.worker) return;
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
      setTimeout(() => { if (!this.closing) this.startWorker(); }, this.options.restartDelayMs ?? RESTART_DELAY_MS);
      return;
    }
    this.disable();
  }

  private dispatch(): void {
    if (!this.ready || !this.worker || this.inFlight || this.disabled) return;
    if (this.queue.length === 0) {
      this.settleFlushWaiters();
      this.requestWorkerCloseIfDrained();
      return;
    }
    const samples = this.queue.splice(0, METRICS_BATCH_SIZE);
    const batch: InFlightBatch = {
      id: this.nextBatchId++,
      samples,
      droppedSnapshot: this.pendingDropped,
    };
    this.inFlight = batch;
    this.batchesSent += 1;
    this.maximumBatchSize = Math.max(this.maximumBatchSize, samples.length);
    this.maximumInFlightBatches = Math.max(this.maximumInFlightBatches, 1);
    const request: MetricsWorkerRequest = {
      type: 'batch',
      id: batch.id,
      samples,
      droppedSampleCount: batch.droppedSnapshot,
      lastDropMs: batch.droppedSnapshot > 0 ? Date.now() : undefined,
    };
    this.worker.postMessage(request);
  }

  private requestWorkerCloseIfDrained(): void {
    if (!this.closing || !this.worker || this.inFlight || this.queue.length > 0) return;
    this.worker.postMessage({ type: 'close' } satisfies MetricsWorkerRequest);
  }

  private outstandingCount(): number {
    return this.queue.length + (this.inFlight?.samples.length ?? 0);
  }

  private accountDropped(count: number): void {
    this.dropped += count;
    this.pendingDropped += count;
  }

  private disable(): void {
    if (this.disabled) return;
    this.disabled = true;
    this.accepting = false;
    if (this.queue.length > 0) {
      this.accountDropped(this.queue.length);
      this.queue.length = 0;
    }
    this.diagnostic('Metrics disabled after the worker failed twice.');
    this.settleFlushWaiters();
    if (this.closing) this.finishClose();
  }

  private async forceTerminate(): Promise<void> {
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
    if (worker) await worker.terminate();
    this.finishClose();
  }

  private finishClose(): void {
    if (this.closeTimer) clearTimeout(this.closeTimer);
    this.closeTimer = undefined;
    const resolve = this.resolveClose;
    this.resolveClose = undefined;
    resolve?.();
  }

  private settleFlushWaiters(): void {
    if (this.outstandingCount() !== 0 && !this.disabled) return;
    for (const waiter of [...this.flushWaiters]) this.finishFlush(waiter, !this.disabled);
  }

  private finishFlush(waiter: FlushWaiter, flushed: boolean): void {
    const index = this.flushWaiters.indexOf(waiter);
    if (index < 0) return;
    this.flushWaiters.splice(index, 1);
    clearTimeout(waiter.timer);
    waiter.resolve(flushed);
  }

  private diagnostic(message: string): void {
    const now = Date.now();
    if (now - this.lastDiagnosticMs < DIAGNOSTIC_THROTTLE_MS) return;
    this.lastDiagnosticMs = now;
    this.options.onDiagnostic?.(sanitize(message));
  }
}

function requirePath(value: string, name: string): void {
  if (!String(value ?? '').trim()) throw new Error(`An explicit metrics worker ${name} is required.`);
}

function sanitize(value: unknown): string {
  const message = value instanceof Error ? value.message : String(value);
  return message.replace(/[\x00-\x1f\x7f]+/g, ' ').trim().slice(0, ERROR_LIMIT);
}
