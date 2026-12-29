import { z } from 'zod';

const number = z.number().finite();
const nullable = number.nullable();
const timestamp = number.nonnegative();
export const jobSchema = z.object({
  timing_source: z.enum(['platform', 'component']).optional(),
  dlrover_uid: z.string().nullable().optional(),
  queue_seconds: number.nonnegative().nullable().optional(),
  last_queue_at: timestamp.nullable().optional(),
  schedule_type: z.string().nullable().optional(),
  resource_pool: z.string().nullable().optional(),
  actual_seconds: z.number().finite().nonnegative().nullable().optional(),
  uid: z.string(),
  name: z.string(),
  cluster: z.string(),
  namespace: z.string(),
  status: z.enum(['running', 'completed', 'failed', 'cancelled', 'unknown']),
  job_type: z.string().nullable().optional(),
  platform_type: z.string().nullable().optional(),
  platform_task_id: z.string().nullable().optional(),
  elasticity_enabled: z.boolean().nullable().optional(),
  submitted_at: z.number().nullable().optional(),
  completed_at: z.number().nullable().optional(),
});
export const evaluationSchema = z.object({
  stage: z.enum(['prediction', 'exploration']),
  objective: z.enum(['time', 'gpu_hours', 'cluster_jct', 'unknown']),
  work_unit: z.enum(['steps', 'samples', 'tokens', 'unknown']),
  data_source: z.enum(['mock', 'http', 'unknown']),
  valid: z.boolean(),
  observed_at: timestamp.nullable(),
  max_age_seconds: number.nonnegative().nullable(),
  time_gain_seconds: nullable,
  gpu_seconds_saved: nullable,
  gain_ratio: nullable,
  min_gain_ratio: nullable,
  baseline_throughput: nullable,
  candidate_throughput: nullable,
  windows: number.int().nonnegative().nullable(),
  state: z.string().nullable(),
  reported: z.boolean().nullable(),
});
export const eventSchema = z.object({
  id: z.string(),
  plan_id: z.string().nullable(),
  occurred_at: timestamp,
  ended_at: timestamp.nullish(),
  type: z.enum(['expand', 'shrink', 'other']),
  trigger: z.string(),
  before_gpus: nullable,
  target_gpus: nullable,
  actual_gpus: nullable,
  execution_status: z.enum(['pending', 'running', 'completed', 'failed', 'skipped', 'unknown']),
  recovery_status: z.string(),
  conclusion: z.enum([
    'prediction_passed',
    'accepted',
    'retained',
    'inconclusive',
    'failed',
    'rejected',
    'unknown',
  ]),
  interruption_basis: z
    .enum(['control_estimate', 'worker_processes', 'training_progress'])
    .nullable()
    .optional(),
  reason: z.string(),
  interruption_seconds: nullable,
  interruption_start: timestamp.nullable(),
  interruption_end: timestamp.nullable(),
  evaluation: evaluationSchema.nullable(),
  stages: z.array(
    z.object({
      name: z.string(),
      at: timestamp,
      reported_at: timestamp.optional(),
      time_upper_bound: z.boolean().optional(),
    }),
  ),
  before_finish_at: timestamp.nullable(),
  after_finish_at: timestamp.nullable(),
});
export const dashboardSchema = z.object({
  schema_version: z.literal(1),
  generated_at: timestamp,
  job: jobSchema,
  jct: z.object({
    actual_seconds: number.nonnegative().nullable().optional(),
    elapsed_seconds: number.nonnegative().nullable().optional(),
    measurement_status: z.enum(['completed', 'running', 'unavailable']).optional(),
    submitted_at: timestamp.nullable(),
    completed_at: timestamp.nullable(),
    baseline_seconds: number.positive().nullable(),
    baseline_frozen_at: timestamp.nullable(),
    baseline_source: z.enum(['estimate', 'control_run', 'unavailable']),
    baseline_description: z.string(),
    baseline_basis: z
      .object({
        total_steps: number.int().positive(),
        average_steps_per_second: number.positive(),
        queue_seconds: number.nonnegative().nullable(),
        data_source: z.string(),
      })
      .nullish(),
  }),
  latest_evaluation: evaluationSchema.nullable(),
  summary: z.object({
    attempted: number.int().nonnegative().nullable(),
    succeeded: number.int().nonnegative().nullable(),
    failed: number.int().nonnegative().nullable(),
    complete: z.boolean(),
  }),
  series: z.object({
    windows: z
      .array(
        z.object({
          start: timestamp,
          end: timestamp,
          throughput: number.nonnegative(),
          source: z.string(),
          evaluated_at: timestamp,
          candidate: nullable,
        }),
      )
      .optional(),
    work_unit: z.enum(['steps', 'samples', 'tokens', 'unknown']),
    points: z.array(
      z.object({
        at: timestamp,
        gpus: number.nonnegative().nullable(),
        throughput: number.nonnegative().nullable(),
      }),
    ),
  }),
  events: z.array(eventSchema),
  missing_data: z.array(z.string()),
});
export type Dashboard = z.infer<typeof dashboardSchema>;
export type ElasticEvent = z.infer<typeof eventSchema>;
export type Evaluation = z.infer<typeof evaluationSchema>;
export type Job = z.infer<typeof jobSchema>;
export const jobListSchema = z.object({ items: jobSchema.array() });
