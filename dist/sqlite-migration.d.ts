type MigrationStatus = 'complete' | 'complete_no_source' | 'already_complete';
export interface ImportLegacyMetricsOptions {
    databasePath: string;
    metricsFile: string;
    metricsLockfile: string;
    nowMs?: () => number;
    testHooks?: {
        afterRowsInserted?: () => void;
    };
}
export interface ImportLegacyMetricsResult {
    status: MigrationStatus;
    backupPath?: string;
    importedRowCount: number;
}
export interface ExportLegacyMetricsOptions {
    databasePath: string;
    outputPath: string;
    replace?: boolean;
    nowMs?: () => number;
    testHooks?: {
        afterTemporaryWrite?: () => void;
    };
}
export interface ExportLegacyMetricsResult {
    status: 'created' | 'replaced';
    outputPath: string;
    backupPath?: string;
    rowCount: number;
}
export declare function importLegacyMetrics(options: ImportLegacyMetricsOptions): Promise<ImportLegacyMetricsResult>;
export declare function exportLegacyMetrics(options: ExportLegacyMetricsOptions): ExportLegacyMetricsResult;
export {};
//# sourceMappingURL=sqlite-migration.d.ts.map