import type { RpcMetricSample } from './metrics';
export interface MetricsWorkerPaths {
    databasePath: string;
    metricsFile: string;
    metricsLockfile: string;
}
export interface QueuedMetricSample {
    sample: RpcMetricSample;
    atMs: number;
}
export interface MetricsWorkerTestOptions {
    initializationDelayMs?: number;
    batchFailureCodes?: string[];
    crashOnBatch?: boolean;
    crashOnInitialize?: boolean;
    hangOnClose?: boolean;
    maintenanceNowMs?: number;
    maintenanceFailureCode?: string;
}
export interface MetricsWorkerData {
    paths: MetricsWorkerPaths;
    testOptions?: MetricsWorkerTestOptions;
}
export type MetricsWorkerRequest = {
    type: 'batch';
    id: number;
    samples: QueuedMetricSample[];
    droppedSampleCount: number;
    lastDropMs?: number;
} | {
    type: 'close';
};
export type MetricsWorkerResponse = {
    type: 'ready';
    threadId: number;
    migrationStatus: string;
} | {
    type: 'batch-ack';
    id: number;
    written: number;
    dropped: number;
    persistedDropped: number;
    attempts: number;
    maintenance?: {
        pruned: boolean;
        checkpointed: boolean;
        quickChecked: boolean;
    };
} | {
    type: 'diagnostic';
    code: string;
    message: string;
} | {
    type: 'fatal';
    code: string;
    message: string;
} | {
    type: 'closed';
};
//# sourceMappingURL=metrics-worker-protocol.d.ts.map