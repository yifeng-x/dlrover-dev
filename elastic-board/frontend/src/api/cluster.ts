import { requestJson } from './http';
import { overviewSchema } from '../schemas/cluster';

export function loadOverview(scope: string, signal: AbortSignal) {
  return requestJson('集群总览', `/overview?${scope}`, { signal }, overviewSchema);
}
