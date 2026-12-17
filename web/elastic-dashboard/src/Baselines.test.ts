import { expect, it } from 'vitest';
import { gpuAxisTicks } from './Baselines';

it('自适应纵轴按照可见曲线的最大值留出顶部空间', () => {
  const current = [{value: 2}, {value: null}, {value: 8}];
  const baseline = [{value: 20}];
  expect(gpuAxisTicks(true, current)).toEqual([0, 2, 4, 6, 8, 10]);
  expect(gpuAxisTicks(true, current, baseline)).toEqual([0, 5, 10, 15, 20, 25]);
  expect(gpuAxisTicks(false, current)).toEqual([0, 25, 50, 75, 100]);
});

it('自适应纵轴保留小数刻度，上限限制在 1% 到 100%', () => {
  for (const value of [null, 0, 0.6]) {
    expect(gpuAxisTicks(true, [{value}])).toEqual([0, 0.2, 0.4, 0.6, 0.8, 1]);
  }
  expect(gpuAxisTicks(true, [{value: 90}])).toEqual([0, 20, 40, 60, 80, 100]);
});
