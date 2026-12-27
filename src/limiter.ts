import * as lockfile from 'proper-lockfile';
import { resolvePaths, RpcLimiterPaths } from './paths';
import {
  readState,
  writeStateSync,
  writeState,
  ensureBucket,
  bumpRevision,
} from './state';
import {
  RpcLimiterState,
  ExclusiveState,
  STATE_VERSION,
  ProviderId,
  ProviderState,
  ProviderOutcome,
} from './types';
import { ownerId } from './owner';
import { RpcMetricLabels } from './metrics';
import {
  acquireSharedMetricsClient,
  MetricsHealth,
  SharedMetricsClientOptions,
  SharedMetricsLease,
} from './shared-metrics-client';

const WAIT_REVALIDATE_INTERVAL_MS = 250;

export interface WaitOptions {
  route?: import('../failover').Route;
  /** Opaque label for logging/debug, e.g. 'getMultipleAccounts'. */
  label?: string;
  /** Structured labels for shared metrics. */
  metrics?: RpcMetricLabels;
  /**
   * If set, the wait rejects with DeadlineExceededError if a slot cannot be
   * reserved before this wall-clock time. The bot should set this to the
   * call's own timeout, so a slow limiter cannot make the RPC call double-timeout.
   */
  deadlineMs?: number;
  /**
   * If set, sleep no more than this many ms past the reserved grant time.
   * Useful for "give up gracefully" semantics on very long waits.
   */
  maxWaitMs?: number;
}

export interface AcquireExclusiveOptions {
  /** Tie-break: higher wins. Fleet rental passes rentPerDay. */
  priorityHint?: number;
}

export type AcquireExclusiveResult =
  | { ok: true; ownerId: string; untilMs: number }
  | { ok: false; reason: 'preempted' | 'min-normal-violated' | 'cooldown'; holder?: ExclusiveState; retryAfterMs?: number };

/**
 * Provider that the limiter routed this `wait()` to. The bot should send
 * the corresponding RPC to `getProviderUrls()[result.provider]`.
 */
export interface WaitResult {
  provider: ProviderId;
}

export interface RpcLimiterOptions {
  /** Shared state directory override; otherwise resolves via RPC_LIMITER_HOME / ~/.rpc_limiter. */
  homeOverride?: string;
  /** Override the config fields (e.g. when per-bot override is set). */
  configOverride?: Partial<
    Pick<RpcLimiterState, 'enabled' | 'limits'>
  > & {
    providers?: Partial<Record<ProviderId, { rpcBaseUrl?: string; apiKey?: string }>>;
    buckets?: Record<string, { intervalMs: number }>;
  };
  /** Override Date.now for tests. */
  now?: () => number;
  /** Override sleep for tests. */
  sleep?: (ms: number) => Promise<void>;
  /** Override proper-lockfile lock options, mostly for tests. */
  lockOptions?: lockfile.LockOptions;
  /** Disable metrics or customize the asynchronous metrics worker. */
  metrics?: false | SharedMetricsClientOptions;
}

export class RpcLimiter {
  private paths: RpcLimiterPaths;
  private state: RpcLimiterState;
  private selfId: string;
  private now: () => number;
  private sleep: (ms: number) => Promise<void>;
  private lockOptions: lockfile.LockOptions;
  private configOverride: RpcLimiterOptions['configOverride'];
  private metrics?: SharedMetricsLease;

  constructor(opts: RpcLimiterOptions = {}) {
    this.paths = resolvePaths(opts.homeOverride);
    this.selfId = ownerId();
    this.now = opts.now ?? (() => Date.now());
    this.sleep =
      opts.sleep ??
      ((ms: number) =>
        ms > 0 ? new Promise((resolve) => setTimeout(resolve, ms)) : Promise.resolve());
    this.lockOptions = {
      stale: 5_000,
      retries: { retries: 50, minTimeout: 5, maxTimeout: 50, factor: 1.2 },
      realpath: false,
      ...(opts.lockOptions ?? {}),
    };
    this.configOverride = opts.configOverride;

    // Load (or create) state and apply overrides.
    this.state = readState(this.paths.stateFile, this.now());
    this.applyConfigOverride();
    if (opts.metrics !== false) {
      try {
        this.metrics = acquireSharedMetricsClient(this.paths, opts.metrics);
      } catch {
        // Metrics are observational and must never prevent limiter construction.
      }
    }
  }

  /** Wait until all currently queued metric samples have been processed or the deadline is reached. */
  flushMetrics(deadlineAtMs: number): Promise<boolean> {
    return this.metrics?.flush(deadlineAtMs) ?? Promise.resolve(false);
  }

  /** Release this limiter's shared metrics client and close its worker when this is the final user. */
  closeMetrics(deadlineAtMs: number): Promise<void> {
    return this.metrics?.close(deadlineAtMs) ?? Promise.resolve();
  }

  /** Return non-sensitive process-local metrics worker health information. */
  getMetricsHealth(): MetricsHealth {
    return this.metrics?.health() ?? {
      queued: 0,
      inFlight: 0,
      dropped: 0,
      persistedDropped: 0,
      batchesSent: 0,
      maximumBatchSize: 0,
      maximumInFlightBatches: 0,
      restarts: 0,
      disabled: true,
      ready: false,
      sharedUsers: 0,
      closed: true,
    };
  }

  /**
   * Reserve a slot in the named bucket. Sleeps until the slot is granted
   * (or until deadlineMs, whichever comes first). Returns the provider the
   * caller should send the RPC to.
   *
   * Provider selection:
   *   - If another process holds a `fleet:aggressive` exclusive, prefer
   *     `main` so the aggressive race can use `fallback` directly.
   *   - Otherwise round-robin 50/50 between main and fallback.
   *   - In either case, a provider in cooldown (cooldownUntilMs > now) is
   *     skipped; if both are in cooldown, the call still returns a provider
   *     (caller will see a clear network error).
   *
   * Steps:
   *   1. Acquire the cross-process lockfile.
   *   2. Read state; if an exclusive is held by a *live* owner, reserve
   *      a grant time after the exclusive ends.
   *   3. Pick a provider.
   *   4. Reserve the next slot in the bucket: grantMs = max(now, nextSlotMs).
   *   5. Write back nextSlotMs = grantMs + intervalMs.
   *   6. Release the lockfile.
   *   7. Sleep until grantMs, or fail with DeadlineExceededError.
   */
  async wait(bucketName: string, opts: WaitOptions = {}): Promise<WaitResult> {
    if (!this.state.enabled) {
      // Limiter disabled: pass through. Default to 'main' for the caller's URL.
      return { provider: 'main' };
    }

    const deadline = opts.deadlineMs;
    const maxWait = opts.maxWaitMs;

    while (true) {
      const requestedAtMs = this.now();
      const decision = await this.withLock(() => {
        const ex = this.state.exclusive;
        // Only flip routing to main while the fleet race is actually live.
        // An expired exclusive (untilMs <= now) means the race is over and
        // we should go back to round-robin.
        const preferMain =
          !!(ex && ex.ownerId !== this.selfId && ex.label === 'fleet:aggressive' && ex.untilMs > this.now());
        const provider: ProviderId = opts.route
          ? require('../failover').reserve(opts.route, this.state, this.now(), buildProviderUrl,
              (apply: (state: RpcLimiterState, now: number) => void) => this.withLock(() => apply(this.state, this.now())))
          : this.pickProvider(preferMain);
        const grantMs = this.reserveSlot(bucketName);
        return { grantMs, provider };
      });
      const grantMs = decision.grantMs;
      const provider = decision.provider;
      const now = this.now();
      const sleepMs = grantMs - now;
      const totalWaitMs = Math.max(0, grantMs - requestedAtMs);

      if (sleepMs <= 0) {
        this.recordWaitMetric(bucketName, opts, totalWaitMs, false, provider);
        return { provider };
      }
      if (maxWait !== undefined && sleepMs > maxWait) {
        this.recordWaitMetric(bucketName, opts, totalWaitMs, true, provider);
        throw new WaitTimeoutError(
          `wait('${bucketName}', label='${opts.label ?? ''}') would sleep ${sleepMs}ms > maxWaitMs ${maxWait}ms`
        );
      }
      if (deadline !== undefined) {
        const remaining = deadline - now;
        if (sleepMs > remaining) {
          this.recordWaitMetric(bucketName, opts, totalWaitMs, true, provider);
          throw new DeadlineExceededError(
            `wait('${bucketName}', label='${opts.label ?? ''}') would sleep ${sleepMs}ms past deadlineMs ${deadline}ms`
          );
        }
      }
      let remainingSleepMs = sleepMs;
      let requeue = false;
      while (remainingSleepMs > 0) {
        const chunkMs = Math.min(remainingSleepMs, WAIT_REVALIDATE_INTERVAL_MS);
        await this.sleep(chunkMs);
        remainingSleepMs = grantMs - this.now();
        if (await this.shouldRequeueReservedSlot(requestedAtMs)) {
          requeue = true;
          break;
        }
      }
      if (requeue) {
        continue;
      }
      this.recordWaitMetric(bucketName, opts, totalWaitMs, false, provider);
      return { provider };
    }
  }

  /**
   * Try to acquire the exclusive window. Loser gets a `preempted` result
   * and is expected to abort the cycle (no queue, no retry inside the limiter).
   *
   * Resolution order:
   *   1. No exclusive held → win.
   *   2. Held by self (re-entrant) → refresh untilMs and return ok.
   *   3. Held by another live owner:
   *      - earlier acquiredAtMs wins
   *      - tie → higher priorityHint wins
   *      - final tie → lex order of ownerId
   *      - if we lose → return preempted.
   *   4. Held by a dead owner (untilMs well past) → take over.
   */
  async acquireExclusive(
    label: string,
    maxDurationMs: number,
    opts: AcquireExclusiveOptions = {}
  ): Promise<AcquireExclusiveResult> {
    if (!this.state.enabled) {
      return { ok: true, ownerId: this.selfId, untilMs: this.now() + maxDurationMs };
    }

    const cap = this.state.limits.maxExclusiveMs;
    const requested = Math.max(0, Math.min(maxDurationMs, cap));
    const priorityHint = opts.priorityHint ?? 0;

    return this.withLock(() => {
      const now = this.now();
      const existing = this.state.exclusive;

      // Enforce minNormalMsBetweenExclusives for *new* exclusive acquires only.
      if (!existing) {
        const lastEnd = this.state.lastExclusiveEndedAtMs;
        if (lastEnd !== null) {
          const gap = now - lastEnd;
          if (gap < this.state.limits.minNormalMsBetweenExclusives) {
            const retryAfter = this.state.limits.minNormalMsBetweenExclusives - gap;
            return { ok: false, reason: 'min-normal-violated' as const, retryAfterMs: retryAfter };
          }
        }
      }

      if (existing) {
        // Re-entrant: same owner, refresh untilMs.
        if (existing.ownerId === this.selfId) {
          existing.untilMs = Math.max(existing.untilMs, now + requested);
          existing.label = label;
          existing.priorityHint = priorityHint;
          this.cancelQueuedSlots(now);
          bumpRevision(this.state);
          return { ok: true, ownerId: this.selfId, untilMs: existing.untilMs };
        }

        // Stale: take over after a small grace.
        const STALE_GRACE_MS = 2_000;
        if (existing.untilMs < now - STALE_GRACE_MS) {
          this.state.exclusive = this.makeExclusive(label, requested, priorityHint, now);
          this.state.lastExclusiveEndedAtMs = null;
          this.cancelQueuedSlots(now);
          bumpRevision(this.state);
          return { ok: true, ownerId: this.selfId, untilMs: this.state.exclusive.untilMs };
        }

        // Live other owner: resolve.
        const winner = compareExclusive(existing, this.makeExclusive(label, requested, priorityHint, now));
        if (winner !== 'self') {
          return { ok: false, reason: 'preempted' as const, holder: existing };
        }
        // We win by priority; take over.
        this.state.exclusive = this.makeExclusive(label, requested, priorityHint, now);
        this.state.lastExclusiveEndedAtMs = null;
        this.cancelQueuedSlots(now);
        bumpRevision(this.state);
        return { ok: true, ownerId: this.selfId, untilMs: this.state.exclusive.untilMs };
      }

      // No exclusive held.
      this.state.exclusive = this.makeExclusive(label, requested, priorityHint, now);
      this.state.lastExclusiveEndedAtMs = null;
      this.cancelQueuedSlots(now);
      bumpRevision(this.state);
      return { ok: true, ownerId: this.selfId, untilMs: this.state.exclusive.untilMs };
    });
  }

  /**
   * Bump the exclusive's untilMs by extraMs. Capped at state.limits.maxExclusiveMs
   * past the original acquiredAtMs. Returns the new untilMs.
   *
   * If we no longer own the exclusive (e.g. another process took it over
   * after we lost priority), returns null.
   */
  async extendExclusive(extraMs: number): Promise<number | null> {
    if (!this.state.enabled) return null;

    return this.withLock(() => {
      const ex = this.state.exclusive;
      if (!ex || ex.ownerId !== this.selfId) {
        return null;
      }
      const cap = this.state.limits.maxExclusiveMs;
      const hardCeiling = ex.acquiredAtMs + cap;
      const newUntil = Math.min(hardCeiling, ex.untilMs + Math.max(0, extraMs));
      ex.untilMs = newUntil;
      bumpRevision(this.state);
      return ex.untilMs;
    });
  }

  /**
   * Release the exclusive if we hold it. Always succeeds (idempotent).
   * Records lastExclusiveEndedAtMs so subsequent acquires respect the
   * min-normal gap.
   */
  async releaseExclusive(): Promise<void> {
    if (!this.state.enabled) return;

    await this.withLock(() => {
      const ex = this.state.exclusive;
      if (!ex) return;
      if (ex.ownerId !== this.selfId) {
        // Not ours; nothing to do.
        return;
      }
      this.state.exclusive = null;
      this.state.lastExclusiveEndedAtMs = this.now();
      bumpRevision(this.state);
    });
  }

  /**
   * Report the outcome of a request made to a specific provider. The limiter
   * tracks a sliding failure count; on `limits.failureThreshold` transient
   * non-`ok` outcomes the provider is put into cooldown for `limits.cooldownMs`.
   * A confirmed hard quota failure is kept out of normal selection for a
   * longer bounded window so a healthy fallback can carry traffic immediately.
   *
   * This is how bots signal "this account just 429'd" → the limiter routes
   * the next `wait()` to the other provider.
   */
  async recordProviderOutcome(
    provider: ProviderId,
    outcome: ProviderOutcome,
  ): Promise<void> {
    if (!this.state.enabled) return;

    await this.withLock(() => {
      const p = this.state.providers[provider];
      if (!p) return;
      if (outcome === 'ok') {
        p.failures = 0;
        p.cooldownUntilMs = null;
        p.quotaExhaustedUntilMs = null;
      } else if (outcome === 'quota_exhausted') {
        p.failures = 0;
        p.cooldownUntilMs = null;
        p.quotaExhaustedUntilMs = this.now() + 24 * 60 * 60 * 1000;
      } else {
        p.failures = (p.failures + 1) | 0;
        if (p.failures >= this.state.limits.failureThreshold) {
          p.cooldownUntilMs = this.now() + this.state.limits.cooldownMs;
          p.failures = 0; // reset; cooldown takes over until expiry
        }
      }
      bumpRevision(this.state);
    });
  }

  /**
   * Pick a provider for the next `wait()`. Honors cooldown (a provider in
   * cooldown is never picked unless the other is also unavailable). If
   * `preferMain` is true and main is available, main wins regardless of
   * the round-robin counter. Otherwise round-robins 50/50.
   *
   * Must be called under the lockfile.
   */
  private pickProvider(preferMain: boolean): ProviderId {
    const now = this.now();
    const main = this.state.providers.main;
    const fallback = this.state.providers.fallback;
    const isAvailable = (p: ProviderState) =>
      Boolean(p.rpcBaseUrl) &&
      (p.cooldownUntilMs === null || p.cooldownUntilMs <= now) &&
      (p.quotaExhaustedUntilMs === null || p.quotaExhaustedUntilMs <= now);
    const mainAvail = isAvailable(main);
    const fallbackAvail = isAvailable(fallback);

    if (preferMain) {
      if (mainAvail) return 'main';
      if (fallbackAvail) return 'fallback';
      return 'main';
    }

    if (mainAvail && fallbackAvail) {
      const pick: ProviderId = this.state.providersRoundRobinCounter % 2 === 0 ? 'main' : 'fallback';
      this.state.providersRoundRobinCounter = (this.state.providersRoundRobinCounter + 1) | 0;
      return pick;
    }
    if (mainAvail) return 'main';
    if (fallbackAvail) return 'fallback';

    const mainQuotaExhausted = main.quotaExhaustedUntilMs !== null && main.quotaExhaustedUntilMs > now;
    const fallbackQuotaExhausted = fallback.quotaExhaustedUntilMs !== null && fallback.quotaExhaustedUntilMs > now;
    if (mainQuotaExhausted && !fallbackQuotaExhausted && Boolean(fallback.rpcBaseUrl)) return 'fallback';
    if (fallbackQuotaExhausted && !mainQuotaExhausted && Boolean(main.rpcBaseUrl)) return 'main';
    return 'main';
  }

  /**
   * Get the full RPC URL (with api-key) for a provider. Empty string if
   * the provider has no base URL configured.
   */
  getProviderUrl(provider: ProviderId): string {
    return buildProviderUrl(this.state.providers[provider]);
  }

  /**
   * Get full RPC URLs for both providers in one call.
   */
  getProviderUrls(): Record<ProviderId, string> {
    return {
      main: buildProviderUrl(this.state.providers.main),
      fallback: buildProviderUrl(this.state.providers.fallback),
    };
  }

  /**
   * Read-only status snapshot. Returns a shallow copy.
   */
  status(): Omit<RpcLimiterState, never> {
    // No lock; this is best-effort and only for CLI / debug.
    return JSON.parse(JSON.stringify(readState(this.paths.stateFile, this.now()))) as RpcLimiterState;
  }

  /** Expose the resolved paths (useful for the CLI). */
  getPaths(): RpcLimiterPaths {
    return this.paths;
  }

  /** Expose the self owner id. */
  getSelfId(): string {
    return this.selfId;
  }

  // -------- internal --------

  private reserveSlot(bucketName: string): number {
    const bucket = ensureBucket(this.state, bucketName, 1_000);
    const now = this.now();
    const ex = this.state.exclusive;

    let floor = now;
    if (ex && ex.ownerId !== this.selfId) {
      // Held by another process: floor is at least the exclusive's end.
      if (ex.untilMs > floor) {
        floor = ex.untilMs;
      }
    }

    const grant = Math.max(floor, bucket.nextSlotMs);
    bucket.nextSlotMs = grant + bucket.intervalMs;
    bumpRevision(this.state);
    return grant;
  }

  private async shouldRequeueReservedSlot(requestedAtMs: number): Promise<boolean> {
    return this.withLock(() => {
      const ex = this.state.exclusive;
      if (ex && ex.ownerId !== this.selfId && ex.acquiredAtMs >= requestedAtMs) {
        return true;
      }
      const lastExclusiveEndedAtMs = this.state.lastExclusiveEndedAtMs;
      return lastExclusiveEndedAtMs !== null && lastExclusiveEndedAtMs >= requestedAtMs;
    });
  }

  private cancelQueuedSlots(now: number): void {
    for (const bucket of Object.values(this.state.buckets)) {
      if (bucket.nextSlotMs > now) {
        bucket.nextSlotMs = now;
      }
    }
  }

  private makeExclusive(
    label: string,
    requestedMs: number,
    priorityHint: number,
    now: number
  ): ExclusiveState {
    return {
      ownerId: this.selfId,
      label,
      acquiredAtMs: now,
      untilMs: now + requestedMs,
      priorityHint,
    };
  }

  private applyConfigOverride(): void {
    if (!this.configOverride) return;
    if (this.configOverride.enabled !== undefined) this.state.enabled = this.configOverride.enabled;
    if (this.configOverride.limits !== undefined) {
      this.state.limits = { ...this.state.limits, ...this.configOverride.limits };
    }
    if (this.configOverride.providers) {
      for (const id of ['main', 'fallback'] as const) {
        const override = this.configOverride.providers[id];
        if (!override) continue;
        if (override.rpcBaseUrl !== undefined) this.state.providers[id].rpcBaseUrl = override.rpcBaseUrl;
        if (override.apiKey !== undefined) this.state.providers[id].apiKey = override.apiKey;
      }
    }
    if (this.configOverride.buckets) {
      for (const [name, def] of Object.entries(this.configOverride.buckets)) {
        const existing = this.state.buckets[name];
        if (existing) {
          existing.intervalMs = def.intervalMs;
        } else {
          this.state.buckets[name] = { nextSlotMs: 0, intervalMs: def.intervalMs };
        }
      }
    }
  }

  private async withLock<T>(fn: () => T): Promise<T> {
    // Ensure lockfile exists; lockfile() will create it if missing.
    if (!require('fs').existsSync(this.paths.lockfile)) {
      require('fs').writeFileSync(this.paths.lockfile, '');
    }
    const release = await lockfile.lock(this.paths.lockfile, this.lockOptions);
    try {
      // Re-read state under lock to get freshest view.
      this.state = readState(this.paths.stateFile, this.now());
      this.applyConfigOverride();
      const result = fn();
      writeStateSync(this.paths.stateFile, this.state);
      return result;
    } finally {
      try {
        await release();
      } catch {
        // best-effort
      }
    }
  }

  private recordWaitMetric(
    bucketName: string,
    opts: WaitOptions,
    waitMs: number,
    rejected: boolean,
    provider: ProviderId,
  ): void {
    const labels = opts.metrics;
    const method = labels?.method ?? opts.label ?? bucketName;

    try {
      this.metrics?.record({
        app: labels?.app,
        profile: labels?.profile,
        method,
        bucket: bucketName,
        provider,
        waitMs,
        rejected,
      }, this.now());
    } catch {
      // Metrics must never block or fail RPC scheduling.
    }
  }
}

/**
 * Compare two exclusives. Returns 'existing' if the existing holder wins,
 * 'self' if the new request wins.
 *
 * Rules:
 *   - earlier acquiredAtMs wins
 *   - tie → higher priorityHint wins
 *   - complete tie → existing holder wins (sticky / live-holder default).
 *     This is intentional: a new process must not kick out a live holder
 *     when nothing has changed, even on a hash-tie. To force a takeover
 *     after a priority change, the new requester must use a higher
 *     priorityHint.
 */
function compareExclusive(existing: ExclusiveState, challenger: ExclusiveState): 'existing' | 'self' {
  if (existing.acquiredAtMs < challenger.acquiredAtMs) return 'existing';
  if (existing.acquiredAtMs > challenger.acquiredAtMs) return 'self';
  if (existing.priorityHint > challenger.priorityHint) return 'existing';
  if (existing.priorityHint < challenger.priorityHint) return 'self';
  return 'existing';
}

/**
 * Build a full RPC URL from a ProviderState (base + api-key query param).
 * Returns empty string when the provider has no base URL.
 */
function buildProviderUrl(p: ProviderState): string {
  if (!p.rpcBaseUrl) return '';
  if (!p.apiKey) return p.rpcBaseUrl;
  try {
    const url = new URL(p.rpcBaseUrl);
    url.searchParams.set('api-key', p.apiKey);
    return url.toString();
  } catch {
    const separator = p.rpcBaseUrl.includes('?') ? '&' : '?';
    return `${p.rpcBaseUrl}${separator}api-key=${encodeURIComponent(p.apiKey)}`;
  }
}

export class DeadlineExceededError extends Error {
  readonly kind = 'deadline-exceeded';
  constructor(message: string) {
    super(message);
    this.name = 'DeadlineExceededError';
  }
}

export class WaitTimeoutError extends Error {
  readonly kind = 'wait-timeout';
  constructor(message: string) {
    super(message);
    this.name = 'WaitTimeoutError';
  }
}

// Re-export for completeness.
export { RpcLimiterState, ExclusiveState, STATE_VERSION, ProviderId, ProviderState };
export { resolvePaths } from './paths';
