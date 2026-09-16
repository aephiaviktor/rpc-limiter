"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
const worker_threads_1 = require("worker_threads");
const metrics_worker_runtime_1 = require("./metrics-worker-runtime");
if (worker_threads_1.isMainThread || !worker_threads_1.parentPort) {
    throw new Error('The metrics worker entry must run in a worker thread.');
}
void (0, metrics_worker_runtime_1.runMetricsWorker)(worker_threads_1.parentPort, worker_threads_1.workerData);
//# sourceMappingURL=metrics-worker.js.map