import { type ElasticEvent, type Job } from '../../domain/dashboard';

export type QueueSnapshot = { jobs: number | null; waitMinutes: number | null; gpus: number | null };
type ResourceSample = {
  total_gpus?: number;
  allocated_gpus?: number;
  running_jobs?: number;
  queued_jobs?: number;
};
export type Metrics = {
  gpu_markers?: TrendMarker[];
  resource_series?: (ResourceSample | null)[];
  gpu_source?: string;
  queue_source?: string;
  gpu_series?: (number | null)[];
  gpu_coverage?: number | null;
  queue?: QueueSnapshot;
  gpu_utilization?: number | null;
  queue_p50_seconds?: number | null;
  effective_events?: number | null;
  total_jobs: number;
  measured_jobs: number;
  mean_seconds: number | null;
  p50_seconds: number | null;
  p95_seconds: number | null;
};
export type Snapshot = {
  id: string;
  name: string;
  kind: string;
  resource_pool: string;
  strategy?: string;
  start: number;
  end: number;
  cutoff: number;
  metrics: Metrics;
};
export const names: Record<string, string> = { disabled: '非弹性基线', enabled: '弹性基线' };
export const local = (s: number) => new Date((s + 28800) * 1000).toISOString().slice(0, 16);
export const epoch = (v: string) => Date.parse(v + '+08:00') / 1000;
export const minuteValue = (v: number) => (v / 60).toLocaleString('zh-CN', { maximumFractionDigits: 1 });
export const minutes = (v: number | null | undefined) => (v == null ? '—' : minuteValue(v) + ' 分钟');
export const day = 86400;
export type EventRecord = Pick<ElasticEvent, 'id' | 'occurred_at' | 'type'>;
export type TrendMarker = { at: number; kind: 'expand' | 'shrink'; job: string };
export type Activity = {
  name?: string;
  scaling_records?: EventRecord[];
  effective_records?: Pick<ElasticEvent, 'id' | 'occurred_at' | 'type'>[];
  failed_attempts?: number;
  expanded: number;
  shrunk: number;
  adjusted: number;
  effective: number;
  complete: boolean;
};

export function period(a: number, b: number) {
  const offset = local(a).slice(0, 4) === local(b).slice(0, 4) ? 5 : 0;
  return local(a).slice(offset).replace('T', ' ') + ' – ' + local(b).slice(offset).replace('T', ' ');
}

export type OverviewData = { jobs: Job[]; metrics: Metrics; activity: Record<string, Activity | null> };
