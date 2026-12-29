import { z } from 'zod';

export const API_PREFIX = '/api/v1/elastic';

const messages = new Map([
  ['INVALID_FILTER', '筛选参数不正确'],
  ['INVALID_JOB_UID', '任务标识无效'],
  ['JOB_NOT_FOUND', '任务不存在'],
  ['INVALID_BASELINE', '基线参数不符合要求'],
  ['FILTER_OPTIONS_UNAVAILABLE', '集群与资源池选项暂不可用'],
  ['STORE_UNAVAILABLE', '数据存储服务暂不可用'],
  ['BASELINE_STORAGE_UNAVAILABLE', '基线存储服务暂不可用'],
  ['DATA_UNAVAILABLE', '数据暂不可用'],
  ['GPU_UTILIZATION_UNAVAILABLE', 'GPU 利用率查询失败'],
  ['LOW_CODE_TASKS_UNAVAILABLE', '低开平台任务查询失败'],
]);

export class RequestError extends Error {
  constructor(
    readonly status: number,
    readonly code?: string,
    readonly hint?: string,
  ) {
    super(hint || `HTTP ${status}`);
  }
}

export function errorMessage(error: unknown, fallback: string) {
  return error instanceof RequestError && error.hint ? error.hint : fallback;
}

const errorSchema = z.object({ code: z.string().optional(), message: z.string().optional() });

async function responseError(response: Response, path: string) {
  const result = errorSchema.safeParse(await response.json().catch(() => null));
  const { code, message } = result.success ? result.data : {};
  const conflict = response.status === 409 && path === '/baselines';
  const validation = response.status === 422 && code === 'INVALID_BASELINE';
  const hint = (conflict || validation) && message ? message : messages.get(code ?? '');
  return new RequestError(response.status, code, hint);
}

export function jsonPost(body: object, signal?: AbortSignal): RequestInit {
  return {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
    signal,
  };
}

export async function requestJson<T>(
  operation: string,
  path: `/${string}`,
  options: RequestInit,
  schema: z.ZodType<T>,
): Promise<T> {
  let status: number | undefined;
  try {
    const response = await fetch(API_PREFIX + path, { credentials: 'same-origin', ...options });
    status = response.status;
    if (!response.ok) throw await responseError(response, path);
    const body: unknown = await response.json().catch((cause) => {
      if (options.signal?.aborted || !(cause instanceof SyntaxError)) throw cause;
      throw new RequestError(response.status, 'INVALID_RESPONSE', operation + '返回的数据格式不正确');
    });
    const parsed = schema.safeParse(body);
    if (!parsed.success)
      throw new RequestError(response.status, 'INVALID_RESPONSE', operation + '返回的数据格式不正确');
    return parsed.data;
  } catch (error) {
    if (!options.signal?.aborted)
      console.error('[弹性看板]', operation, options.method ?? 'GET', path, status, error);
    throw error;
  }
}
