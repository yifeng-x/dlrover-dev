import { requestJson, jsonPost } from './http';
import { baselineListSchema, baselineSchema } from '../schemas/cluster';

export async function loadBaselines(query: URLSearchParams, signal: AbortSignal) {
  const { items } = await requestJson('基线列表', `/baselines?${query}`, { signal }, baselineListSchema);
  return items;
}

type BaselineForm = {
  cluster: string;
  resource_pool: string;
  name: string;
  kind: string;
  strategy: string;
  confirmed: boolean;
  start: number;
  end: number;
  preview_id?: string;
  preview_cutoff?: number;
};

export function submitBaseline(path: '' | '/preview', body: BaselineForm) {
  return requestJson(path ? '预览基线' : '保存基线', `/baselines${path}`, jsonPost(body), baselineSchema);
}
