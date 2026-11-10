import { useEffect, useState } from 'react';

export async function fetchJson(path, params = {}) {
  const query = new URLSearchParams(
    Object.entries(params).filter(([, v]) => v !== undefined && v !== null && v !== '')
  ).toString();
  const res = await fetch(`/api${path}${query ? `?${query}` : ''}`);
  if (!res.ok) {
    const body = await res.json().catch(() => ({}));
    throw new Error(body.detail || `${res.status} ${res.statusText}`);
  }
  return res.json();
}

/**
 * Fetches `path` and re-fetches every `refreshMs` (0 = once).
 * Keeps the last good data while a refresh is in flight or fails.
 */
export function useApi(path, params = {}, refreshMs = 0) {
  const key = JSON.stringify(params);
  const [state, setState] = useState({ data: null, error: null, loading: true, updatedAt: null });

  useEffect(() => {
    if (!path) return undefined;
    let cancelled = false;
    setState((s) => ({ ...s, loading: true }));

    const load = () =>
      fetchJson(path, JSON.parse(key))
        .then((data) => !cancelled && setState({ data, error: null, loading: false, updatedAt: new Date() }))
        .catch((err) => !cancelled && setState((s) => ({ ...s, error: err.message, loading: false })));

    load();
    const id = refreshMs ? setInterval(load, refreshMs) : null;
    return () => {
      cancelled = true;
      if (id) clearInterval(id);
    };
  }, [path, key, refreshMs]);

  return state;
}
