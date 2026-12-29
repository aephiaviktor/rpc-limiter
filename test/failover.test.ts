import { it, expect } from 'vitest';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { RpcLimiter } from '../src/limiter';
import { resolvePaths } from '../src/paths';
import { readState, writeStateSync } from '../src/state';
import { dispatch, outageReason, type Route } from '../failover';

it('routes under the shared lock, reuses signed bytes and retries main without probes', async () => {
  const homeOverride = mkdtempSync(join(tmpdir(), 'rpc-routes-'));
  try {
    let now = Date.now();
    const file = resolvePaths(homeOverride).stateFile;
    const state = readState(file, now);
    for (const role of ['main', 'fallback', 'fallback2']) {
      Object.assign(state.providers, { [role]: { rpcBaseUrl: 'https://' + role + '.invalid' } });
    }
    writeStateSync(file, state);
    const make = () => new RpcLimiter({ homeOverride, now: () => now, metrics: false, sleep: async ms => { now += ms; } });
    const first = make(), second = make();
    const admit = (client: RpcLimiter) => async (route: Route) => { await client.wait('tx:shared', { route }); };
    const seen: string[] = [];
    const bytes = Buffer.from([8, 1]);
    const send = async (url: string, role: string) => {
      seen.push(role);
      expect(url).toBe('https://' + role + '.invalid');
      if (role !== 'fallback2') throw new Error('503 Service unavailable');
      return bytes;
    };
    expect(await dispatch(admit(first), send)).toBe(bytes);
    expect(await dispatch(admit(second), send)).toBe(bytes);
    expect(seen).toEqual(['main', 'fallback', 'fallback2', 'fallback2']);
    now += 31000;
    const active = () => (readState(file, now) as any).orderedRouting.active;
    expect(active()).toBe('fallback2');
    expect(await dispatch(admit(first), async (_, role) => {
      expect(active()).toBe('fallback2');
      return role;
    })).toBe('main');
    expect(active()).toBe('main');
    expect(await dispatch(admit(first), async (_, role) => {
      if (role === 'main') throw new Error('unrecognized transport problem');
      return null;
    })).toBeNull();
    expect(active()).toBe('fallback');
    now += 31000;
    let attempts = 0;
    await expect(dispatch(admit(second), async () => { attempts++; throw new Error('429 Too many requests'); })).rejects.toThrow('429');
    expect(attempts).toBe(1);
    expect(active()).toBe('fallback');
  } finally { rmSync(homeOverride, { recursive: true, force: true }); }
});

it('limits failover to endpoint failures', () => {
  for (const message of ['Max usage reached', 'Simulation failed: 503', 'invalid params', 'insufficient funds', '401 Unauthorized']) {
    expect(outageReason(new Error(message))).toBeNull();
  }
  for (const message of ['fetch failed', 'ECONNRESET', '504', 'request timed out', 'node is unhealthy']) {
    expect(outageReason(new Error(message))).toBeTruthy();
  }
});
