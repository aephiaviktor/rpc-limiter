# rpc_limiter

Cross-process RPC rate limiter + exclusive-window scheduler for Solana bots
that share a single Helius API key.

## Why

8 bots (GM Market Bot, SA Crew Bot, 3× LM Market Bot, 3× Fleet Rental Bot) all
hit the same Helius key. Throttling started when their combined RPS exceeded
the per-key budget. This library is a tiny cross-process scheduler that:

- Reserves 1 RPS (configurable) of normal RPC traffic across all 8 processes.
- Lets fleet rental bots claim a hard 4-second exclusive window before
  aggressive transactions, so no other bot's RPC request lands in the middle.

## Install

```bash
npm install rpc_limiter
# or for dev: npm link
```

## Configure

State lives in `~/.rpc_limiter/state.json` (override via `RPC_LIMITER_HOME`).
`state.json` remains the authoritative live limiter and settings state.

Initialize via the CLI:

```bash
rpc-limiter set providers.main.apiKey=61b4b51d-... \
             providers.main.rpcBaseUrl=https://mainnet.helius-rpc.com \
             providers.fallback.apiKey=<your fallback key> \
             providers.fallback.rpcBaseUrl=<your fallback url> \
             buckets.rpc:shared.intervalMs=1000 \
             limits.maxExclusiveMs=30000 \
             limits.minNormalMsBetweenExclusives=5000
```

Or by hand: create `~/.rpc_limiter/state.json` with the current schema
(`version: 2`, multi-provider):

```json
{
  "version": 2,
  "enabled": true,
  "providers": {
    "main": {
      "rpcBaseUrl": "https://mainnet.helius-rpc.com",
      "apiKey": "61b4b51d-...",
      "failures": 0,
      "cooldownUntilMs": null,
      "quotaExhaustedUntilMs": null
    },
    "fallback": {
      "rpcBaseUrl": "",
      "apiKey": "",
      "failures": 0,
      "cooldownUntilMs": null,
      "quotaExhaustedUntilMs": null
    }
  },
  "providersRoundRobinCounter": 0,
  "buckets": { "rpc:shared": { "nextSlotMs": 0, "intervalMs": 1000 } },
  "limits": {
    "maxExclusiveMs": 30000,
    "minNormalMsBetweenExclusives": 5000,
    "cooldownMs": 3600000,
    "failureThreshold": 3
  },
  "exclusive": null,
  "lastExclusiveEndedAtMs": null,
  "revision": 0
}
```

Version 1 state (single top-level `apiKey`/`rpcBaseUrl`) is migrated one-way
on read into `providers.main`.

## Use in a bot

```ts
import { RpcLimiter } from 'rpc_limiter';

const limiter = new RpcLimiter({
  configOverride: settings.useRpcLimiter
    ? { /* optional per-bot override */ }
    : { enabled: false },
});

// Before every RPC:
await limiter.wait('rpc:shared', {
  label: 'getMultipleAccounts',
  metrics: {
    app: 'GM Market Bot',
    profile: 'default',
    method: 'getMultipleAccounts',
  },
  deadlineMs: 5000, // abort if slot can't be reserved in time
});
const res = await fetch(rpcUrl, { /* ... */ });
```

## Fleet rental exclusive pattern

```ts
const result = await limiter.acquireExclusive(
  'fleet:aggressive',
  settings.aggressivePhaseWindowMs, // 4000ms typical, comes from bot settings
  { priorityHint: settings.rentPerDay } // higher wins on tie
);

if (!result.ok) {
  log.warn(`preempted by ${result.holder?.ownerId} label=${result.holder?.label}`);
  return; // skip this cycle
}

try {
  // aggressive phase logic
  if (needsMore) {
    await limiter.extendExclusive(remainingBudgetMs);
  }
} finally {
  await limiter.releaseExclusive();
}
```

## Preemption rules

When two processes race for the exclusive, the winner is decided by:

1. **Earlier `acquiredAtMs` wins.** The first process to call `acquireExclusive`
   gets the lock. Other contenders get `{ ok: false, reason: 'preempted' }`
   and must abort their cycle.
2. **Tie → higher `priorityHint` wins.** Fleet rental passes `rentPerDay` so
   a higher-rent bot can take over a lower-rent bot that's already mid-cycle.
3. **Complete tie → existing holder is sticky.** Live holder wins on a
   complete tie (same `acquiredAtMs`, same `priorityHint`).

`minNormalMsBetweenExclusives` (default 5s) is enforced server-side to
prevent a misbehaving fleet-rental loop from starving the other 7 bots.

## CLI

```bash
rpc-limiter status         # full state.json (includes provider failures/cooldown/quota state)
rpc-limiter dump           # status + bucket summary + exclusive info
rpc-limiter metrics        # last 24h vs previous 7-day average (from SQLite)
rpc-limiter metrics --json # machine-readable comparison report
rpc-limiter metrics export --output=<path> --confirm-all-bots-stopped [--replace]
                           # rollback export: rebuild legacy metrics.json from SQLite
rpc-limiter set k=v ...    # dotted-key=value pairs
rpc-limiter reset          # restore defaults
rpc-limiter path           # print resolved paths
```

`metrics` reads current counters from `rpc-limiter.sqlite` once the one-time
migration has completed. Before migration it falls back to a read-only report
of the legacy `metrics.json` (or an explicit pre-migration message).

`metrics export` reconstructs the exact legacy `metrics.json` structure for
rollback. It never overwrites an existing output automatically, and it requires
the explicit `--confirm-all-bots-stopped` flag. **Stop GM and all three LM bots
before rollback/export** — only the exported file itself can be replaced with
`--replace` after a verified timestamped backup.

## How it works

- `~/.rpc_limiter/rpc.lock` — `proper-lockfile` lockfile, 5s stale timeout.
- `~/.rpc_limiter/state.json` — atomic writes via tmp+rename, version 2 schema.
  This file remains authoritative for limiter enforcement.
- `~/.rpc_limiter/metrics.lock` — lock used only to coordinate the one-time
  legacy `metrics.json` import.
- `~/.rpc_limiter/metrics.json` — legacy rolling counters; read once during
  migration and preserved afterward as rollback evidence. Normal limiter
  operation no longer writes it.
- `~/.rpc_limiter/rpc-limiter.sqlite` — SQLite (WAL) metrics store. Requires
  SQLite **3.51.3 or newer**; workers/CLI refuse older runtimes.

Per-call flow:

1. Acquire lock.
2. Read state.
3. If an exclusive is held by a *live* owner, reserve a grant time
   after `exclusive.untilMs`. Otherwise reserve at `max(now, nextSlotMs)`.
4. Write back `nextSlotMs = grantMs + intervalMs`.
5. Release lock.
6. Sleep until `grantMs` (or fail with `DeadlineExceededError`).

The scheduler lock is held only for the few milliseconds of state read/write.
The sleep happens outside the lock, so 8 bots can hold reserved slots
in flight simultaneously.

## Metrics

`wait()` accepts optional structured metrics labels:

```ts
await limiter.wait('rpc:shared', {
  label: 'Connection.getParsedTokenAccountsByOwner()',
  metrics: {
    app: 'LM Market Bot',
    profile: 'MUD',
    method: 'getParsedTokenAccountsByOwner',
  },
});
```

The limiter normalizes common Solana/Helius methods, so
`getParsedTokenAccountsByOwner` and `getTokenAccountsByOwner` both roll up as
`GET_TOKEN_ACCOUNTS_BY_OWNER`; `sendRawTransaction` rolls up as
`SEND_TRANSACTION`.

Metrics are stored in SQLite (`rpc-limiter.sqlite`, WAL mode) separately from
scheduler state, with tiered retention:

- minute buckets: 48 hours
- hour buckets: 30 days
- day buckets: 180 days

Recording is asynchronous and isolated: metric samples are queued to a worker
thread with a bounded queue (256 samples) and never block or fail `wait()`.
Maintenance (5-minute pruning, hourly passive WAL checkpoint, daily
`quick_check`) is coordinated across processes.

On first start, the worker performs a one-time import of the legacy
`metrics.json` into SQLite, verifies row counts, totals, and row digests, and
creates a verified timestamped backup of the JSON source. The original
`metrics.json` stays untouched.

Use `rpc-limiter metrics` to compare the last 24h against the average day over
the previous seven UTC days, including the largest source deltas by app/profile.

### Legacy JSON writer (deprecated)

`recordRpcMetric`/`writeMetricsSync` remain publicly exported only for
backwards compatibility. Normal limiter operation does not use them; the
active production path writes metrics exclusively through the SQLite worker.

## Per-bot settings

Each bot has its own `useRpcLimiter` checkbox (default false, rollout safety)
and an optional `rpcLimiterOverrides` object for per-bot deviation.

- Off → bot uses its own API key + URL, no limiter. Today.
- On with no overrides → bot reads the shared config.
- On with overrides → per-bot fields override shared.

## Telemetry hooks

Log every `wait()` that slept > 100ms, every `preempted`, and every
exclusive acquire/release. That gives you the data to tune
`intervalMs` and `minNormalMsBetweenExclusives` later.

## Tests

```bash
npm install
npm run build
npm test
```

Full suite runs under Electron 42.7.1 (SQLite 3.53.1): unit, atomic-write,
multi-process coordination, SQLite storage, migration/export, worker/queue,
limiter integration, and CLI tests.
