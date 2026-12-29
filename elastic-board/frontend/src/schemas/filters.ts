import { z } from 'zod';

export const filterOptionsSchema = z.object({
  items: z.array(z.object({ cluster: z.string(), resource_pools: z.array(z.string()) })),
});
export type FilterOptions = z.infer<typeof filterOptionsSchema>['items'];
