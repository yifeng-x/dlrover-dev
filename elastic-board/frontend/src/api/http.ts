export class RequestError extends Error {
  constructor(
    message: string,
    readonly formHint?: string,
  ) {
    super(message);
  }
}

export async function requestJson<T>(
  operation: string,
  path: string,
  options: RequestInit,
  decode: (body: any) => T,
): Promise<T> {
  let response: Response | undefined;
  try {
    response = await fetch(path, { credentials: 'same-origin', ...options });
    if (!response.ok) {
      const body = await response.json().catch(() => null);
      const validation = response.status === 422 && body?.code === 'INVALID_BASELINE';
      const conflict = response.status === 409 && path === '/api/v1/elastic/baselines';
      const hint = (validation || conflict) && typeof body?.message === 'string' ? body.message : undefined;
      throw new RequestError(`HTTP ${response.status}`, hint);
    }
    return decode(await response.json());
  } catch (error) {
    if (!options.signal?.aborted) {
      console.error('[弹性看板]', operation, options.method ?? 'GET', path, response?.status, error);
    }
    throw error;
  }
}
