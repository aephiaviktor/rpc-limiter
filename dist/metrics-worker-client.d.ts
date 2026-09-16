import { Worker } from 'worker_threads';
import type { RpcMetricSample } from './metrics';
import type { MetricsWorkerData, MetricsWorkerPaths } from './metrics-worker-protocol';
export declare const METRICS_QUEUE_CAPACITY = 256;
export declare const METRICS_BATCH_SIZE = 32;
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
export declare class MetricsWorkerClient {
    private readonly options;
    private worker?;
    private readonly queue;
    private inFlight?;
    private accepting;
    private ready;
    private disabled;
    private closing;
    private restartCount;
    private nextBatchId;
    private dropped;
    private pendingDropped;
    private persistedDropped;
    private batchesSent;
    private maximumBatchSize;
    private maximumInFlightBatches;
    private workerThreadId?;
    private closePromise?;
    private resolveClose?;
    private closeTimer?;
    private lastDiagnosticMs;
    private intentionalTermination;
    private readonly flushWaiters;
    constructor(options: MetricsWorkerClientOptions);
    record(sample: RpcMetricSample, atMs?: number): boolean;
    getStats(): MetricsWorkerClientStats;
    flush(deadlineAtMs: number): Promise<boolean>;
    close(deadlineAtMs: number): Promise<void>;
    private startWorker;
    private handleMessage;
    private handleExit;
    private dispatch;
    private requestWorkerCloseIfDrained;
    private outstandingCount;
    private accountDropped;
    private disable;
    private forceTerminate;
    private finishClose;
    private settleFlushWaiters;
    private finishFlush;
    private diagnostic;
}
//# sourceMappingURL=metrics-worker-client.d.ts.map