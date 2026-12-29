import { requestJson } from './http';
import { filterOptionsSchema } from '../schemas/filters';

export function loadFilterOptions(signal: AbortSignal) {
  return requestJson('集群与资源池选项', '/filter-options', { signal }, filterOptionsSchema);
}
