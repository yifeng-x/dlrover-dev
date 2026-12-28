import { requestJson } from './http';
import { z } from 'zod';
import { dashboardSchema, jobSchema } from '../domain/dashboard';
import { demoDashboard, demoJobs } from '../mocks/dashboard';

export const DEFAULT_POOL = 'default';
export type Mode = 'demo' | 'api';

export async function loadJobs(
  mode: Mode,
  signal: AbortSignal,
  filters: { job_type?: string; cluster?: string; resource_pool?: string } = {},
) {
  if (mode === 'demo')
    return {
      items: demoJobs.filter(
        (j) =>
          (!filters.job_type || filters.job_type === j.job_type) &&
          (!filters.cluster || filters.cluster === j.cluster) &&
          (!filters.resource_pool ||
            filters.resource_pool === DEFAULT_POOL ||
            filters.resource_pool === j.resource_pool),
      ),
    };
  const query = new URLSearchParams({ resource_pool: DEFAULT_POOL, ...filters }).toString();
  return requestJson('作业列表', '/api/v1/elastic/jobs' + (query ? '?' + query : ''), { signal }, (body) =>
    z.object({ items: z.array(jobSchema) }).parse(body),
  );
}
export async function loadDashboard(mode: Mode, uid: string, signal: AbortSignal) {
  if (mode === 'demo') return dashboardSchema.parse(demoDashboard(uid));
  return requestJson(
    '任务分析',
    `/api/v1/elastic/jobs/${encodeURIComponent(uid)}/dashboard`,
    { signal },
    (body) => {
      const result = dashboardSchema.parse(body);
      if (result.job.uid !== uid) throw new Error('接口返回的作业 UID 不匹配，已拒绝显示。');
      return result;
    },
  );
}
