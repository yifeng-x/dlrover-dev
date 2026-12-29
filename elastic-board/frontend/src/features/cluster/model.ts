export type { QueueSnapshot, Metrics, Snapshot, EventRecord, TrendMarker, Activity, OverviewData } from '../../schemas/cluster';

export const names: Record<string, string> = { disabled: '非弹性基线', enabled: '弹性基线' };
export const local = (s: number) => new Date((s + 28800) * 1000).toISOString().slice(0, 16);
export const epoch = (v: string) => Date.parse(v + '+08:00') / 1000;
export const minuteValue = (v: number) => (v / 60).toLocaleString('zh-CN', { maximumFractionDigits: 1 });
export const minutes = (v: number | null | undefined) => (v == null ? '—' : minuteValue(v) + ' 分钟');
export const day = 86400;
export function period(a: number, b: number) {
  const offset = local(a).slice(0, 4) === local(b).slice(0, 4) ? 5 : 0;
  return local(a).slice(offset).replace('T', ' ') + ' – ' + local(b).slice(offset).replace('T', ' ');
}
