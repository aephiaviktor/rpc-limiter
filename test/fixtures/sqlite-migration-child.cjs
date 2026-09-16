'use strict';

require('ts-node/register/transpile-only');
const { importLegacyMetrics } = require('../../src/sqlite-migration');

const [databasePath, metricsFile, metricsLockfile] = process.argv.slice(2);

importLegacyMetrics({ databasePath, metricsFile, metricsLockfile })
  .then((result) => {
    process.stdout.write(JSON.stringify(result));
  })
  .catch((error) => {
    process.stderr.write(String(error && error.stack ? error.stack : error));
    process.exitCode = 1;
  });
