import { requestJson, jsonPost } from './http';
import { syncStatusSchema } from '../schemas/sync';

type Scope = { cluster: string; resource_pool: string; history_day: string };

export function startTaskSync(scope: Scope, force: boolean, signal: AbortSignal) {
  return requestJson('同步任务信息', '/task-sync', jsonPost({ ...scope, force }, signal), syncStatusSchema);
}
export function loadSyncStatus(scope: Scope, signal: AbortSignal) {
  return requestJson(
    '查询同步进度',
    `/task-sync?${new URLSearchParams(scope)}`,
    { signal },
    syncStatusSchema,
  );
}
