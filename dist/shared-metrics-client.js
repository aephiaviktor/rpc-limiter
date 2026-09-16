"use strict";
var __createBinding = (this && this.__createBinding) || (Object.create ? (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    var desc = Object.getOwnPropertyDescriptor(m, k);
    if (!desc || ("get" in desc ? !m.__esModule : desc.writable || desc.configurable)) {
      desc = { enumerable: true, get: function() { return m[k]; } };
    }
    Object.defineProperty(o, k2, desc);
}) : (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    o[k2] = m[k];
}));
var __setModuleDefault = (this && this.__setModuleDefault) || (Object.create ? (function(o, v) {
    Object.defineProperty(o, "default", { enumerable: true, value: v });
}) : function(o, v) {
    o["default"] = v;
});
var __importStar = (this && this.__importStar) || (function () {
    var ownKeys = function(o) {
        ownKeys = Object.getOwnPropertyNames || function (o) {
            var ar = [];
            for (var k in o) if (Object.prototype.hasOwnProperty.call(o, k)) ar[ar.length] = k;
            return ar;
        };
        return ownKeys(o);
    };
    return function (mod) {
        if (mod && mod.__esModule) return mod;
        var result = {};
        if (mod != null) for (var k = ownKeys(mod), i = 0; i < k.length; i++) if (k[i] !== "default") __createBinding(result, mod, k[i]);
        __setModuleDefault(result, mod);
        return result;
    };
})();
Object.defineProperty(exports, "__esModule", { value: true });
exports.acquireSharedMetricsClient = acquireSharedMetricsClient;
const path = __importStar(require("path"));
const metrics_worker_client_1 = require("./metrics-worker-client");
const sharedClients = new Map();
function acquireSharedMetricsClient(paths, options = {}) {
    const key = path.resolve(paths.databasePath);
    let entry = sharedClients.get(key);
    if (!entry) {
        entry = {
            client: new metrics_worker_client_1.MetricsWorkerClient({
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
            return !closed && entry.client.record(sample, atMs);
        },
        flush(deadlineAtMs) {
            return closed ? Promise.resolve(false) : entry.client.flush(deadlineAtMs);
        },
        async close(deadlineAtMs) {
            if (closed)
                return;
            closed = true;
            entry.references = Math.max(0, entry.references - 1);
            if (entry.references !== 0)
                return;
            if (sharedClients.get(key) === entry)
                sharedClients.delete(key);
            await entry.client.close(deadlineAtMs);
        },
        health() {
            return { ...entry.client.getStats(), sharedUsers: entry.references, closed };
        },
    };
}
//# sourceMappingURL=shared-metrics-client.js.map