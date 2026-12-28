import { useEffect, useState } from 'react';
import type { DashboardState } from '../../backend/src/types.ts';

/** Receives the full dashboard state every second. The browser reconnects by itself. */
export function useDashboard() {
  const [state, setState] = useState<DashboardState | null>(null);
  const [connected, setConnected] = useState(false);
  useEffect(() => {
    const stream = new EventSource('/api/stream');
    stream.onopen = () => setConnected(true);
    stream.onerror = () => setConnected(false);
    stream.onmessage = (event) => setState(JSON.parse(event.data));
    return () => stream.close();
  }, []);
  return { state, connected };
}

/** Calls the API and returns an error text, or null when it worked. */
export async function call(method: 'POST' | 'DELETE', path: string, body?: object): Promise<string | null> {
  try {
    const response = await fetch(`/api${path}`, {
      method,
      headers: { 'Content-Type': 'application/json' },
      body: body && JSON.stringify(body),
    });
    if (response.ok) return null;
    const answer = await response.json().catch(() => null);
    return answer?.error ?? `The server answered ${response.status}`;
  } catch {
    return 'The server does not answer';
  }
}

export const formatNumber = (value: number) => value.toLocaleString('en-US');
