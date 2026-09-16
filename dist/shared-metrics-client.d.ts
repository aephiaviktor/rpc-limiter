import type { RpcMetricSample } from './metrics';
import { MetricsWorkerClientOptions, MetricsWorkerClientStats } from './metrics-worker-client';
import type { RpcLimiterPaths } from './paths';
export type SharedMetricsClientOptions = Omit<MetricsWorkerClientOptions, 'databasePath' | 'metricsFile' | 'metricsLockfile'>;
export interface MetricsHealth extends MetricsWorkerClientStats {
    sharedUsers: number;
    closed: boolean;
}
export interface SharedMetricsLease {
    record(sample: RpcMetricSample, atMs: number): boolean;
    flush(deadlineAtMs: number): Promise<boolean>;
    close(deadlineAtMs: number): Promise<void>;
    health(): MetricsHealth;
}
export declare function acquireSharedMetricsClient(paths: RpcLimiterPaths, options?: SharedMetricsClientOptions): SharedMetricsLease;
//# sourceMappingURL=shared-metrics-client.d.ts.map