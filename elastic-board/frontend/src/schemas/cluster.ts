import { z } from 'zod';
import { eventSchema, jobSchema } from './jobs';

const number = z.number().finite();
const count = number.int().nonnegative();
const queueSchema = z.object({
  jobs: number.nullable(),
  waitMinutes: number.nullable(),
  gpus: number.nullable(),
});
const resourceSample = z.object({
  total_gpus: number.optional(),
  allocated_gpus: number.optional(),
  running_jobs: number.optional(),
  queued_jobs: number.optional(),
});
const markerSchema = z.object({ at: number, kind: z.enum(['expand', 'shrink']), job: z.string() });
const recordSchema = eventSchema.pick({ id: true, occurred_at: true, type: true });
const activitySchema = z.object({
  name: z.string().optional(),
  scaling_records: recordSchema.array().optional(),
  effective_records: recordSchema.array().optional(),
  failed_attempts: count.optional(),
  expanded: count,
  shrunk: count,
  adjusted: count,
  effective: count,
  complete: z.boolean(),
});

// Older snapshots may lack GPU samples, queue information and event markers.
const metricsSchema = z.object({
  total_jobs: count,
  measured_jobs: count,
  mean_seconds: number.nullable(),
  p50_seconds: number.nullable(),
  p95_seconds: number.nullable(),
  gpu_markers: markerSchema.array().optional(),
  resource_series: resourceSample.nullable().array().optional(),
  gpu_source: z.string().optional(),
  queue_source: z.string().optional(),
  gpu_series: number.nullable().array().optional(),
  gpu_coverage: number.nullish(),
  queue: queueSchema.optional(),
  gpu_utilization: number.nullish(),
  queue_p50_seconds: number.nullish(),
  effective_events: count.nullish(),
});

export const baselineSchema = z
  .object({
    id: z.string(),
    name: z.string(),
    kind: z.string(),
    resource_pool: z.string(),
    strategy: z.string().nullish(),
    start: number,
    end: number,
    cutoff: number,
    metrics: metricsSchema,
  })
  .passthrough();
export const baselineListSchema = z.object({ items: baselineSchema.array() });
export const overviewSchema = z.object({
  jobs: jobSchema.array(),
  metrics: metricsSchema,
  activity: z.record(activitySchema.nullable()),
});
export type QueueSnapshot = z.infer<typeof queueSchema>;
export type Metrics = z.infer<typeof metricsSchema>;
export type Snapshot = z.infer<typeof baselineSchema>;
export type EventRecord = z.infer<typeof recordSchema>;
export type TrendMarker = z.infer<typeof markerSchema>;
export type Activity = z.infer<typeof activitySchema>;
export type OverviewData = z.infer<typeof overviewSchema>;
