import { requestJson } from '../../api/http';
import { jobSchema } from '../../domain/dashboard';
import type { OverviewData, Snapshot } from './model';

const endpoint = '/api/v1/elastic/baselines';

export function loadBaselines(query: URLSearchParams, signal: AbortSignal) {
  return requestJson('基线列表', endpoint + '?' + query, { signal }, (json) => json.items as Snapshot[]);
}

export function loadOverview(scope: string, signal: AbortSignal) {
  return requestJson(
    '集群总览',
    '/api/v1/elastic/overview?' + scope,
    { signal },
    (body) => ({ ...body, jobs: jobSchema.array().parse(body.jobs) }) as OverviewData,
  );
}

export async function submitBaseline(path: '' | '/preview', body: object): Promise<Snapshot> {
  return requestJson(
    path ? '预览基线' : '保存基线',
    endpoint + path,
    {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    },
    (json) => json as Snapshot,
  );
}
