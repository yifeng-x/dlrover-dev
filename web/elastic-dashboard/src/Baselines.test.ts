import { expect, it } from 'vitest';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { gpuAxisTicks, GpuTrend, overlapNotice } from './Baselines';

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

const start = Date.parse('2026-12-16T16:35:00+08:00') / 1000;
const end = start + 86400;
const offset = 75 * 60;
const baseline = {
  label: '弹性基线', start, end,
  metrics: {gpu_series: [20, null, 10], gpu_utilization: 15},
  markers: [{at:start, kind:'expand' as const, job:'历史任务'},
    {at:end, kind:'shrink' as const, job:'边界任务'}],
};
const current = {
  label:'当前周期', start:start+offset, end:end+offset,
  metrics:{gpu_series:[5, 7], gpu_utilization:6},
  markers:[{at:end, kind:'shrink' as const, job:'当前任务'}],
};

it('重叠比例以当前周期时长为分母，首尾相接不算重叠', () => {
  expect(overlapNotice(current, baseline)).toContain('94.79%');
  expect(overlapNotice({start:end-60,end:end+60}, baseline)).toContain('50.00%');
  expect(overlapNotice({start:end,end:end+60}, baseline)).toBeNull();
});

it('两图共享纵轴但分别使用各自的时间、均值及周期内事件', () => {
  const html = renderToStaticMarkup(createElement(GpuTrend,{current,baseline}));
  const [,top,bottom] = html.split('class="gpu-period"');
  expect(top).toContain('12-16 17:50 – 12-17 17:50');
  expect(top).toContain('平均 6.00%');
  expect(top).toContain('当前任务');
  expect(top).not.toContain('历史任务');
  expect(bottom).toContain('12-16 16:35 – 12-17 16:35');
  expect(bottom).toContain('平均 15.00%');
  expect(bottom).toContain('历史任务');
  expect(bottom).not.toContain('当前任务');
  expect(bottom).not.toContain('边界任务');
  expect(html.match(/纵轴 0～25%/g)).toHaveLength(2);
});

it('未选基线仅显示当前图，无采样的旧基线不影响当前图', () => {
  const single = renderToStaticMarkup(createElement(GpuTrend,{current}));
  expect(single).not.toContain('展示基线');
  expect(single.match(/class="gpu-plot"/g)).toHaveLength(1);
  const empty = renderToStaticMarkup(createElement(GpuTrend,{
    current, baseline:{...baseline,metrics:{gpu_series:[null]},markers:undefined}
  }));
  expect(empty).toContain('弹性基线暂无 GPU 平均使用率采样');
  expect(empty).toContain('未保存弹性事件明细');
  expect(empty).toContain('当前任务');
});
