const base = import.meta.env.VITE_API_URL ?? '';
export async function get<T>(path:string):Promise<T>{const response=await fetch(`${base}/api${path}`);if(!response.ok)throw new Error(`API error ${response.status}`);return response.json() as Promise<T>}
export async function post<T>(path:string):Promise<T>{const response=await fetch(`${base}/api${path}`,{method:'POST'});if(!response.ok)throw new Error(`API error ${response.status}`);return response.json() as Promise<T>}
