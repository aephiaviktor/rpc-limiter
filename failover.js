'use strict';

// Opt-in ordered routing. Unrelated consumers retain the legacy wait policy.
const roles = ['main', 'fallback', 'fallback2'];
const retryAfterMs = 30000;

function availableRole(state, now = Date.now(), seen = new Set()) {
  for (const role of roles) {
    const p = state.providers?.[role];
    if (!p?.rpcBaseUrl) continue;
    // A provider restriction is not an outage. Do not spend another quota.
    if (p.quotaExhaustedUntilMs > now || p.cooldownUntilMs > now) return null;
    if (p.unavailableUntilMs > now || seen.has(role)) continue;
    return role;
  }
  return null;
}

function outageReason(error) {
  const message = [error?.message ?? error, error?.cause?.message, error?.cause?.code, error?.code].join(' ');
  if (/\b429\b|rate.?limit|too many requests|max usage|quota|credits?|unauthori[sz]ed|forbidden|payment required|invalid api.?key|simulation failed|instruction error|custom program error|blockhash not found|block height exceeded|insufficient funds|invalid param|already processed/i.test(message)) return null;
  if (error?.code === -32603 || error?.code === -32004 || error?.code === -32005 || /node is (?:unhealthy|behind)|node unhealthy|minimum context slot has not been reached/i.test(message)) return 'RPC node unavailable';
  if (/timed? ?out|timeout|ETIMEDOUT|\b408\b/i.test(message)) return 'RPC timeout';
  if (/\b5\d\d\b|service unavailable|bad gateway|internal server error/i.test(message)) return 'RPC server error';
  if (/fetch failed|other side closed|socket disconnected|connection terminated|invalid response|unexpected token.*json|failed to fetch|network error|network request failed|socket hang up|connection (closed|refused|reset)|ECONN|ENOTFOUND|EAI_AGAIN|ENETUNREACH|EHOSTUNREACH|UND_ERR_|invalid json|unexpected end of json/i.test(message)) return 'RPC connection failed';
  return null;
}

function switchTo(state, role, reason, now) {
  const from = state.orderedRouting?.active;
  if (from === role) return;
  state.orderedRouting = { active: role, reason, at: now };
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
  switchTo(state, role, state.orderedRouting ? 'Retry preferred endpoint' : 'Initial selection', now);
  route.role = role;
  route.url = url;
  route.report = (reason) => update((latest, at) => {
    const p = latest.providers[role];
    if (!p || urlFor(p) !== url) return;
    p.unavailableUntilMs = at + retryAfterMs;
    switchTo(latest, availableRole(latest, at), reason, at);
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
    try {
      return await invoke(route.url, route.role);
    } catch (error) {
      const reason = outageReason(error);
      if (!reason) throw error;
      route.lastError = error;
      await route.report(reason);
    }
  }
  throw route.lastError;
}

module.exports = { availableRole, dispatch, outageReason, reserve };
