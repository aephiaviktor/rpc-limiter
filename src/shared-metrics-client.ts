import * as path from 'path';
import type { RpcMetricSample } from './metrics';
import {
  MetricsWorkerClient,
  MetricsWorkerClientOptions,
  MetricsWorkerClientStats,
} from './metrics-worker-client';
import type { RpcLimiterPaths } from './paths';

export type SharedMetricsClientOptions = Omit<
  MetricsWorkerClientOptions,
  'databasePath' | 'metricsFile' | 'metricsLockfile'
>;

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

interface SharedEntry {
  client: MetricsWorkerClient;
  references: number;
}

const sharedClients = new Map<string, SharedEntry>();

export function acquireSharedMetricsClient(
  paths: RpcLimiterPaths,
  options: SharedMetricsClientOptions = {},
): SharedMetricsLease {
  const key = path.resolve(paths.databasePath);
  let entry = sharedClients.get(key);
  if (!entry) {
    entry = {
      client: new MetricsWorkerClient({
        databasePath: paths.databasePath,
        metricsFile: paths.metricsFile,
        metricsLockfile: paths.metricsLockfile,
        ...options,
      }),
      references: 0,
    };
    sharedClients.set(key, entry);
  }
  entry.references += 1;
  let closed = false;

  return {
    record(sample, atMs) {
      return !closed && entry!.client.record(sample, atMs);
    },
    flush(deadlineAtMs) {
      return closed ? Promise.resolve(false) : entry!.client.flush(deadlineAtMs);
    },
    async close(deadlineAtMs) {
      if (closed) return;
      closed = true;
      entry!.references = Math.max(0, entry!.references - 1);
      if (entry!.references !== 0) return;
      if (sharedClients.get(key) === entry) sharedClients.delete(key);
      await entry!.client.close(deadlineAtMs);
    },
    health() {
      return { ...entry!.client.getStats(), sharedUsers: entry!.references, closed };
    },
  };
}
