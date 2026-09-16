import { isMainThread, parentPort, workerData } from 'worker_threads';
import { runMetricsWorker } from './metrics-worker-runtime';
import type { MetricsWorkerData } from './metrics-worker-protocol';

if (isMainThread || !parentPort) {
  throw new Error('The metrics worker entry must run in a worker thread.');
}

void runMetricsWorker(parentPort, workerData as MetricsWorkerData);
