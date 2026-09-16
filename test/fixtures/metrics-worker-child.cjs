'use strict';

require('ts-node/register/transpile-only');
const { parentPort, workerData } = require('worker_threads');
const { runMetricsWorker } = require('../../src/metrics-worker-runtime');

runMetricsWorker(parentPort, workerData).catch((error) => {
  parentPort.postMessage({ type: 'fatal', code: 'UNHANDLED_WORKER_FAILURE', message: String(error && error.message || error) });
  process.exitCode = 1;
});
