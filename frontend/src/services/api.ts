const base = import.meta.env.VITE_API_URL ?? '';

function adminHeaders(): HeadersInit {
  const token = sessionStorage.getItem('dataflow-admin-key');
  return token ? { 'X-DataFlow-Admin-Key': token } : {};
}

export async function get<T>(path: string): Promise<T> {
  const response = await fetch(`${base}/api${path}`);
  if (!response.ok) throw new Error(`API error ${response.status}`);
  return response.json() as Promise<T>;
}

export async function post<T>(path: string, payload?: unknown): Promise<T> {
  const response = await fetch(`${base}/api${path}`, {
    method: 'POST',
    headers: { ...adminHeaders(), ...(payload ? { 'Content-Type': 'application/json' } : {}) },
    body: payload ? JSON.stringify(payload) : undefined,
  });
  if (!response.ok) throw new Error(await responseDetail(response));
  return response.json() as Promise<T>;
}

export async function patch<T>(path: string, payload: unknown): Promise<T> {
  const response = await fetch(`${base}/api${path}`, {
    method: 'PATCH', headers: { ...adminHeaders(), 'Content-Type': 'application/json' }, body: JSON.stringify(payload),
  });
  if (!response.ok) throw new Error(await responseDetail(response));
  return response.json() as Promise<T>;
}

export async function remove(path: string): Promise<void> {
  const response = await fetch(`${base}/api${path}`, { method: 'DELETE', headers: adminHeaders() });
  if (!response.ok) throw new Error(await responseDetail(response));
}

async function responseDetail(response: Response): Promise<string> {
  try {
    const body = await response.json() as { detail?: string };
    return body.detail ?? `API error ${response.status}`;
  } catch {
    return `API error ${response.status}`;
  }
}
