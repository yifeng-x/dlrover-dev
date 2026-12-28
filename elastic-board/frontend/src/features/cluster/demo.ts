import { demoJobs, demoDashboard } from '../../mocks/dashboard';
import { isEffectiveEvent } from '../../domain/dashboard';
import { type QueueSnapshot, type Snapshot, names, day } from './model';

export const demoEnd = demoJobs[0].completed_at! + 20 * 60;
// Observed queue snapshots at the ends of the four demo periods.
const demoQueues: QueueSnapshot[] = [
  { jobs: 9, waitMinutes: 72, gpus: 20 },
  { jobs: 15, waitMinutes: 180, gpus: 32 },
  { jobs: 11, waitMinutes: 110, gpus: 24 },
  { jobs: 13, waitMinutes: 143, gpus: 28 },
];
export function demoQueueAt(end: number) {
  const daysAgo = (demoEnd - end) / day;
  return Number.isInteger(daysAgo) ? demoQueues[daysAgo] : undefined;
}
export function exampleBaselines(pool: string): Snapshot[] {
  return Object.entries(names).map(([kind, name], i) => ({
    id: 'demo-' + kind,
    name,
    kind,
    resource_pool: pool,
    start: demoEnd - (i + 2) * day,
    end: demoEnd - (i + 1) * day,
    cutoff: demoEnd,
    metrics: {
      queue: demoQueueAt(demoEnd - (i + 1) * day),
      total_jobs: 20,
      measured_jobs: 18,
      mean_seconds: [7200, 6000][i],
      p50_seconds: 5700,
      p95_seconds: 9000,
      gpu_utilization: [56, 68][i],
      gpu_coverage: [98, 99][i],
      queue_p50_seconds: [720, 600][i],
      effective_events: [0, 6][i],
    },
  }));
}

type DemoForm = Pick<Snapshot, 'name' | 'kind' | 'resource_pool' | 'start' | 'end'> & {
  cluster: string;
  strategy: string;
  confirmed: boolean;
};

export function demoPreview(form: DemoForm): Snapshot {
  const { name, kind, start, end, resource_pool, strategy, cluster } = form;
  if (!(start >= 0 && start < end && end <= demoEnd)) throw new Error('请选择演示统计截止时间前已结束的周期');
  if (!form.confirmed) throw new Error('请确认该周期的弹性配置');
  const scoped = demoJobs.filter((j) => j.cluster === cluster);
  const jobs = scoped.filter((j) => j.submitted_at >= start && j.submitted_at < end);
  const preset = exampleBaselines(resource_pool).find((b) => b.start === start && b.end === end);
  if (!jobs.length && !preset) throw new Error('该周期没有演示样本，请选择当前演示周期或已有基线的完整周期');
  const adjustments = scoped
    .flatMap((j) => demoDashboard(j.uid).events)
    .filter((e) => e.execution_status === 'completed' && e.occurred_at >= start && e.occurred_at < end);
  const activeJobs = scoped.filter(
    (j) => j.submitted_at < end && (j.completed_at == null || j.completed_at >= start),
  );
  const enabledJob = activeJobs.find((j) => j.elasticity_enabled);
  if (kind === 'disabled' && enabledJob)
    throw new Error(`任务「${enabledJob.name}」已开启弹性，请核对基线类型和周期`);
  if (kind === 'enabled' && !enabledJob && preset?.kind !== 'enabled')
    throw new Error('该周期未发现明确开启弹性的任务，请核对基线类型和周期');
  if (kind === 'disabled' && (adjustments.length || (preset && preset.kind !== 'disabled')))
    throw new Error('该演示周期无法确认为全池关闭弹性，请选择全池关闭弹性的样本周期');
  const times = jobs
    .flatMap((j) => (j.actual_seconds == null ? [] : [j.actual_seconds]))
    .sort((a, b) => a - b);
  const metrics = preset?.metrics ?? {
    queue: demoQueueAt(end),
    total_jobs: jobs.length,
    measured_jobs: times.length,
    mean_seconds: times.length ? times.reduce((a, b) => a + b, 0) / times.length : null,
    p50_seconds: times[Math.ceil(times.length * 0.5) - 1] ?? null,
    p95_seconds: times[Math.ceil(times.length * 0.95) - 1] ?? null,
    gpu_utilization: 72,
    gpu_coverage: 98,
    queue_p50_seconds: 480,
    effective_events: jobs.every((j) => demoDashboard(j.uid).summary.complete)
      ? adjustments.filter(isEffectiveEvent).length
      : null,
  };
  return {
    id: 'manual-demo-' + Array.from(crypto.getRandomValues(new Uint32Array(4))).join('-'),
    name,
    kind,
    strategy,
    resource_pool,
    start,
    end,
    cutoff: demoEnd,
    metrics,
  };
}
