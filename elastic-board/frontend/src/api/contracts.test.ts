import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { loadBaselines, submitBaseline } from './baselines';
import { loadOverview } from './cluster';
import { loadFilterOptions } from './filters';
import { loadSyncStatus, startTaskSync } from './sync';
import { errorMessage } from './http';

const signal = new AbortController().signal;
const scope = { cluster: 'test A', resource_pool: 'a/b', history_day: '3' };
const form = {
  cluster: 'test A',
  resource_pool: 'a/b',
  kind: 'disabled',
  strategy: '',
  confirmed: true,
  start: 1,
  end: 3,
  name: 'test',
};
const metrics = { total_jobs: 0, measured_jobs: 0, mean_seconds: null, p50_seconds: null, p95_seconds: null };
const baseline = { ...form, id: 'snapshot', cutoff: 5, strategy: null, metrics };
const fetchMock = vi.fn();

beforeEach(() => {
  vi.stubGlobal('fetch', fetchMock);
  vi.spyOn(console, 'error').mockImplementation(() => {});
});
afterEach(() => {
  fetchMock.mockReset();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});
function reply(data: unknown, status = 200) {
  fetchMock.mockResolvedValueOnce(new Response(JSON.stringify(data), { status }));
}

it('总览保留缺失指标并拒绝错误的指标类型', async () => {
  const data = {
    jobs: [],
    activity: {},
    metrics: { ...metrics, gpu_series: [null, 0], resource_series: [null, {}] },
  };
  reply(data);
  expect(await loadOverview('cluster=c', signal)).toEqual(data);
  reply({ ...data, metrics: { ...metrics, total_jobs: '0' } });
  await expect(loadOverview('cluster=c', signal)).rejects.toMatchObject({ code: 'INVALID_RESPONSE' });
});

it('基线列表、预览和保存使用相同快照模型', async () => {
  reply({ items: [baseline] });
  expect(await loadBaselines(new URLSearchParams({ cluster: 'test A' }), signal)).toEqual([baseline]);
  reply(baseline);
  const preview = await submitBaseline('/preview', form);
  expect(preview.strategy).toBeNull();
  const save = { ...form, preview_id: preview.id, preview_cutoff: preview.cutoff };
  reply(baseline);
  expect(await submitBaseline('', save)).toEqual(baseline);
  expect(fetchMock).toHaveBeenLastCalledWith(
    '/api/v1/elastic/baselines',
    expect.objectContaining({ method: 'POST', body: JSON.stringify(save) }),
  );
  reply({ items: [{ ...baseline, metrics: null }] });
  await expect(loadBaselines(new URLSearchParams(), signal)).rejects.toMatchObject({
    code: 'INVALID_RESPONSE',
  });
});

it.each([
  [409, undefined],
  [422, 'INVALID_BASELINE'],
] as const)('保留基线业务提示 HTTP %i', async (status, code) => {
  reply({ code, message: '请重新预览' }, status);
  await expect(submitBaseline('', form)).rejects.toMatchObject({ hint: '请重新预览', status });
});

it('同步提交使用布尔值，状态轮询编码查询参数并支持取消', async () => {
  reply({ state: 'running', last_success_at: null }, 202);
  expect((await startTaskSync(scope, false, signal)).state).toBe('running');
  expect(fetchMock).toHaveBeenCalledWith(
    '/api/v1/elastic/task-sync',
    expect.objectContaining({ signal, body: JSON.stringify({ ...scope, force: false }) }),
  );
  reply({ state: 'done', last_success_at: 4, cached: true });
  expect((await loadSyncStatus(scope, signal)).cached).toBe(true);
  expect(fetchMock).toHaveBeenLastCalledWith(
    '/api/v1/elastic/task-sync?cluster=test+A&resource_pool=a%2Fb&history_day=3',
    expect.objectContaining({ signal }),
  );
});

it('错误码映射为中文提示，未识别的服务器详情不在页面展示', async () => {
  reply({ code: 'FILTER_OPTIONS_UNAVAILABLE', message: 'internal error' }, 503);
  await expect(loadFilterOptions(signal)).rejects.toThrow('集群与资源池选项暂不可用');
  reply({ code: 'UNKNOWN', message: 'internal error' }, 500);
  await expect(loadFilterOptions(signal).catch((e) => errorMessage(e, '加载失败'))).resolves.toBe('加载失败');
});

it('网关返回 HTML 时隐藏网关内容，区分 HTTP 失败和无效的成功响应', async () => {
  for (const status of [502, 200]) {
    fetchMock.mockResolvedValueOnce(new Response('<html>gateway detail</html>', { status }));
    await expect(loadFilterOptions(signal)).rejects.toMatchObject({
      status,
      code: status === 200 ? 'INVALID_RESPONSE' : undefined,
    });
  }
});
