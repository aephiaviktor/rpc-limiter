'use strict';

// Opt-in ordered routing. Unrelated consumers retain the legacy wait policy.
const roles = ['main', 'fallback', 'fallback2'];
const retryAfterMs = 30000;

function availableRole(state, now = Date.now(), seen = new Set()) {
  for (const role of roles) {
    const p = state.providers?.[role];
    if (!p?.rpcBaseUrl) continue;
    if (p.quotaExhaustedUntilMs > now || p.cooldownUntilMs > now) continue;
    if (p.unavailableUntilMs > now || seen.has(role)) continue;
    return role;
  }
  return null;
}

function restricted(message) {
  return /\b(401|402|403|429)\b|rate[ _-]?limit|too many requests|max usage|quota|credits?|unauthori[sz]ed|forbidden|payment required|invalid api.?key|access denied|usage limit|budget exhausted/i.test(String(message));
}

function terminalError(error) {
  if (restricted(error?.message ?? error) || restricted(error?.code)) return false;
  return /simulation failed|transaction rejected|preflight failure|instruction error|custom program error|blockhash not found|block height exceeded|insufficient funds|invalid param|already processed|signature verification failed/i.test(error?.message ?? error)
    || [-32600, -32601, -32602, -32002, -32003, -32006, -32010, -32012, -32013, -32015].includes(error?.code);
}

// 'stop' propagates a refusal without reporting successful recovery.
async function inspectRpc(response, body) {
  if (!response) return 'Missing response';
  if ([401, 402, 403, 429].includes(response.status)) return 'HTTP ' + response.status;
  let request;
  try { request = JSON.parse(body); } catch { /* opaque body */ }
  let payload;
  if (typeof response.clone !== 'function') return 'Invalid RPC response';
  const raw = await response.clone().text();
  try { payload = JSON.parse(raw); }
  catch { return restricted(raw) ? 'RPC provider refused request' : 'Invalid RPC response'; }
  const replies = Array.isArray(payload) ? payload : [payload];
  if (replies.some(item => item?.error && terminalError(item.error))) return 'stop';
  if (!response.ok) return restricted(raw) ? 'RPC provider refused request' : 'HTTP ' + response.status;
  const requests = Array.isArray(request) ? request : [request];
  if (!replies.length || Array.isArray(payload) !== Array.isArray(request) || requests.length !== replies.length) return 'Incomplete RPC response';
  const expected = new Map(requests.map(item => [item?.id, item]));
  for (const reply of replies) {
    if (!reply || typeof reply !== 'object' || (reply.jsonrpc !== undefined && reply.jsonrpc !== '2.0')) return 'Malformed RPC response';
    if (reply.error) return restricted(reply.error.message) ? 'RPC provider refused request' : 'RPC node unavailable';
    if (!Object.hasOwn(reply, 'result')) return 'Missing RPC result';
    if (expected.has(undefined)) continue;
    if (!expected.has(reply.id)) return 'Unmatched RPC response';
    const method = expected.get(reply.id)?.method;
    expected.delete(reply.id);
    const result = reply.result;
    if (method === 'sendTransaction' && (typeof result !== 'string' || !result.trim())) return 'Missing transaction signature';
    if (result != null && ['getBalance', 'getMultipleAccounts', 'getAccountInfo', 'getLatestBlockhash', 'getSignatureStatuses', 'getTokenAccountBalance', 'getTokenAccountsByOwner', 'simulateTransaction'].includes(method)
        && (typeof result !== 'object' || !Object.hasOwn(result, 'value'))) return 'Missing RPC value';
  }
  return 'ok';
}

const { AsyncLocalStorage } = require('node:async_hooks');
const attempts = new AsyncLocalStorage();

// Solana clients sometimes wrap transport errors. Keep the decision per attempt
// so a refusal cannot turn into a retry when its original error code is lost.
async function checkedFetch(input, init) {
  const timeout = AbortSignal.timeout(30000);
  const signal = init?.signal ? AbortSignal.any([init.signal, timeout]) : timeout;
  const attempt = attempts.getStore();
  try {
    const response = await fetch(input, { ...init, signal });
    const outcome = await inspectRpc(response, init?.body);
    if (outcome === 'stop') {
      if (attempt) attempt.stop = true;
      return response;
    }
    if (outcome !== 'ok') throw new Error(outcome);
    return response;
  } catch (error) {
    if (attempt && (init?.signal?.aborted || terminalError(error))) attempt.stop = true;
    if (timeout.aborted) throw new Error('RPC request timed out');
    throw error;
  }
}

function outageReason(error) {
  if (restricted(error?.message) || restricted(error?.cause?.message)) return 'RPC provider refused request';
  if (terminalError(error) || terminalError(error?.cause) || error?.name === 'AbortError'
    || /\b400 Bad Request|transaction expired|program failed|invalid arguments|invalid request|method not found/i.test(error?.message)) return null;
  return /timeout|timed out/i.test(error?.message) ? 'RPC timeout' : 'No usable RPC result';
}

function switchTo(state, role, reason, now) {
  const from = state.orderedRouting?.active;
  if (from === role && state.orderedRouting?.verified) return;
  state.orderedRouting = { active: role, reason, at: now, verified: true };
}

// Called by wait() inside the same cross-process lock as the bucket reservation.
function reserve(route, state, now, urlFor, update) {
  const role = availableRole(state, now, route.seen);
  if (!role) throw route.lastError || new Error('No shared RPC endpoint is currently available.');
  const url = urlFor(state.providers[role]);
  if (route.urls.has(url)) {
    route.seen.add(role);
    return reserve(route, state, now, urlFor, update);
  }
  const current = state.orderedRouting;
  // A slot reservation is not evidence that the endpoint has recovered.
  route.confirm = current?.verified && current.active === role ? null : () => update((latest, at) => {
    const p = latest.providers[role];
    if (!p || urlFor(p) !== url || p.unavailableUntilMs > at) return;
    switchTo(latest, role, route.reason || (latest.orderedRouting ? 'Endpoint responded' : 'Initial response'), at);
  });
  route.role = role;
  route.url = url;
  route.report = (reason) => update((latest, at) => {
    const p = latest.providers[role];
    if (!p || urlFor(p) !== url) return;
    p.unavailableUntilMs = at + retryAfterMs;
    if (!latest.orderedRouting?.verified || latest.orderedRouting.active === role) switchTo(latest, null, reason, at);
  });
  // The legacy WaitResult groups both alternates under fallback.
  return role === 'main' ? 'main' : 'fallback';
}

async function dispatch(admit, invoke) {
  const route = { seen: new Set(), urls: new Set() };
  for (let attempt = 0; attempt < roles.length; attempt++) {
    route.url = undefined;
    await admit(route);
    if (!route.url) throw new Error('Shared RPC routing is disabled or unsupported.');
    route.seen.add(route.role);
    route.urls.add(route.url);
    const attemptState = { stop: false };
    let result;
    try {
      result = await attempts.run(attemptState, invoke, route.url, route.role);
      if (result === undefined) throw new Error('Missing RPC result');
    } catch (error) {
      const reason = outageReason(error);
      if (attemptState.stop || !reason) throw error;
      route.lastError = error;
      route.reason = reason;
      await route.report(reason);
      continue;
    }
    // A status write failure must never resubmit a successful transaction.
    if (!attemptState.stop && route.confirm) await route.confirm().catch(() => {});
    return result;
  }
  throw route.lastError;
}

module.exports = { checkedFetch, availableRole, dispatch, outageReason, reserve };
