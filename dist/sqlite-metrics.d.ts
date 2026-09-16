import type { RpcMetricSample, RpcMetricsState } from './metrics';
type DatabaseSync = import('node:sqlite').DatabaseSync;
export declare const MINIMUM_SQLITE_VERSION = "3.51.3";
export declare const SQLITE_METRICS_SCHEMA_VERSION = 1;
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
export declare function verifySqliteRuntimeVersion(version: string): string;
export declare class SqliteMetricsStore {
    readonly databasePath: string;
    private database;
    private constructor();
    static open(databasePath: string): SqliteMetricsStore;
    reopen(): void;
    close(): void;
    record(sample: RpcMetricSample, nowMs?: number): void;
    recordBatch(samples: readonly TimestampedRpcMetricSample[], droppedSampleCount?: number, lastDropMs?: number): void;
    readMetrics(): RpcMetricsState;
    prune(nowMs?: number): number;
    runDueMaintenance(nowMs?: number): SqliteMaintenanceResult;
    getLegacyMigrationStatus(): string | undefined;
    getMaintenanceState(): Record<string, number | null>;
    runImmediateTransaction<T>(work: (database: DatabaseSync) => Promise<T> | T): Promise<T>;
    runReadTransaction<T>(work: () => T): T;
    integrityCheck(): string;
    getSchemaVersion(): number;
    getPragmas(): SqliteMetricsPragmas;
    listTables(): string[];
    private configureConnection;
    private initializeOrValidateSchema;
    private createSchema;
    private validateSchema;
    private pruneWithinTransaction;
    private deleteExpiredRows;
    private claimMaintenance;
    private requireDatabase;
}
export {};
//# sourceMappingURL=sqlite-metrics.d.ts.map