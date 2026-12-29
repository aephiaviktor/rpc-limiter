export interface Route { readonly seen: Set<string>; readonly urls: Set<string> }
export type Endpoint = 'main' | 'fallback' | 'fallback2';
export function dispatch<T>(admit: (route: Route) => Promise<void>, invoke: (url: string, role: Endpoint) => Promise<T>): Promise<T>;
export function availableRole(state: unknown, now?: number): Endpoint | null;
export function outageReason(error: unknown): string | null;
export const checkedFetch: typeof fetch;
