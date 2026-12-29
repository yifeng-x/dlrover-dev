import { z } from 'zod';

export const syncStatusSchema = z.object({
  state: z.enum(['idle', 'running', 'done', 'failed']),
  last_success_at: z.number().nullable(),
  cached: z.boolean().optional(),
});
export type SyncStatus = z.infer<typeof syncStatusSchema>;
