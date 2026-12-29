import type { Dashboard, ElasticEvent, Evaluation } from '../schemas/jobs';
export type { Dashboard, ElasticEvent, Evaluation, Job } from '../schemas/jobs';

export function isEffectiveEvent(event: ElasticEvent) {
  return event.execution_status === 'completed' && (event.conclusion === 'accepted' || event.conclusion === 'prediction_passed');
}
export const objectiveLabel = { time: '剩余时间收益率', gpu_hours: '卡时收益率', cluster_jct: '集群加权 JCT 收益率', unknown: '收益率（目标未知）' };
export function finite(value: number | null | undefined): value is number { return typeof value === 'number' && Number.isFinite(value); }
export function fmt(value: number | null | undefined, unit = '', signed = false) { return finite(value) ? `${signed && value > 0 ? '+' : ''}${Number(value.toFixed(2)).toLocaleString('zh-CN')}${unit ? ` ${unit}` : ''}` : '—'; }
export function clock(at: number | null | undefined) { return finite(at) ? new Date(at * 1000).toLocaleTimeString('zh-CN', { timeZone: 'Asia/Shanghai', hour12: false }) : '—'; }
export function jctValues(data: Dashboard) {
  const j = data.jct;
  const computed = data.job.status === 'completed' && finite(j.submitted_at) && finite(j.completed_at) && j.completed_at >= j.submitted_at && j.completed_at <= data.generated_at ? j.completed_at - j.submitted_at : null;
  const actual = j.actual_seconds !== undefined ? (finite(computed) ? j.actual_seconds : null) : computed;
  const baseline = j.baseline_source !== 'unavailable' && finite(j.baseline_frozen_at) ? j.baseline_seconds : null;
  const gain = finite(baseline) && finite(actual) ? baseline - actual : null;
  return { actual, baseline, gain, ratio: finite(gain) && finite(baseline) && baseline > 0 ? gain / baseline : null };
}
export function elapsedJct(data: Dashboard) {
  if (data.job.status !== 'running') return null;
  const j = data.jct;
  if (!finite(j.submitted_at) || j.submitted_at > data.generated_at || j.completed_at !== null) return null;
  return j.elapsed_seconds !== undefined ? j.elapsed_seconds : data.generated_at - j.submitted_at;
}
export function dateTime(at: number | null | undefined) {
  return finite(at) ? new Date(at * 1000).toLocaleString('zh-CN', { timeZone: 'Asia/Shanghai', hour12: false }) : '—';
}
export function gainValue(e: Evaluation | null, key: 'time_gain_seconds' | 'gpu_seconds_saved' | 'gain_ratio') { return e?.valid && finite(e[key]) ? e[key] : null; }
export function filteredEvents(events: ElasticEvent[], filter: string, query: string, from: number) {
  return events.filter(e => e.occurred_at >= from && (filter === 'all' || e.type === filter || e.execution_status === filter) && `${e.id} ${e.plan_id ?? ''} ${e.trigger} ${e.reason}`.toLowerCase().includes(query.toLowerCase())).sort((a,b) => b.occurred_at-a.occurred_at);
}
