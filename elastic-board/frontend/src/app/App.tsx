import { errorMessage } from '../api/http';
import Sidebar, { type Page } from './Sidebar';
import { useFilterOptions } from '../shared/useFilterOptions';
import { useTaskSync } from '../features/task/useTaskSync';
import { useCallback, useEffect, useState } from 'react';
import { Check, Info, RefreshCw, TriangleAlert } from 'lucide-react';
import { DEFAULT_POOL, loadDashboard, loadJobs, type Mode } from '../api/jobs';
import { type Dashboard, type Job, filteredEvents, dateTime } from '../domain/dashboard';
import Trend from '../features/task/Trend';
import ClusterOverview from '../features/cluster/ClusterOverview';
import Badge from '../shared/Badge';
import TaskOverview from '../features/task/TaskOverview';
import EventDetails from '../features/task/EventDetails';
import EventTable from '../features/task/EventTable';

export default function App() {
  const [tab, setTab] = useState<Page>('cluster');
  function navigate(page: Page) {
    setTab(page);
    window.scrollTo(0, 0);
  }
  const [mode, setMode] = useState<Mode>(() =>
    new URLSearchParams(window.location.search).get('mode') === 'demo' ? 'demo' : 'api',
  );
  const [masterJobs, setJobs] = useState<Job[]>([]),
    [chosenUid, setUid] = useState('');
  const jobs = masterJobs;
  const [taskCluster, setTaskCluster] = useState('');
  const elasticJobs = jobs.filter((j) => j.job_type === 'ElasticJob');
  const [refresh, setRefresh] = useState(0);
  const { options, error: filterError } = useFilterOptions(mode === 'api', refresh, tab);
  const clusters =
    mode === 'api'
      ? options.map((o) => o.cluster)
      : [...new Set(elasticJobs.map((j) => j.cluster).filter(Boolean))];
  const cluster = clusters.includes(taskCluster) ? taskCluster : '';
  const pool = DEFAULT_POOL;
  const scopeKey = JSON.stringify([mode, cluster, pool]);
  const [scoped, setScoped] = useState<{ key: string; items: Job[]; error: string } | null>(null);
  const needsScope = tab === 'task' && !!cluster;
  const matchingJobs = needsScope ? (scoped?.key === scopeKey ? scoped.items : []) : elasticJobs;
  const visibleJobs = matchingJobs.filter((job) => clusters.includes(job.cluster));
  const [linkedUid, setLinkedUid] = useState('');

  const uid =
    visibleJobs.find((j) => j.uid === chosenUid)?.uid ?? (linkedUid ? '' : (visibleJobs[0]?.uid ?? ''));
  const [data, setData] = useState<Dashboard | null>(null),
    [jobsError, setJobsError] = useState(''),
    [detailError, setDetailError] = useState(''),
    [listLoading, setListLoading] = useState(true);
  const [detailLoading, setDetailLoading] = useState(false);
  const loading = listLoading || (tab === 'task' && detailLoading);
  const [selected, setSelected] = useState(''),
    [filter, setFilter] = useState('all'),
    [query, setQuery] = useState(''),
    [range, setRange] = useState('all');
  const reload = useCallback(() => setRefresh((n) => n + 1), []);
  const currentJob = visibleJobs.find((j) => j.uid === uid);
  const historicalEnd = currentJob?.completed_at;
  const historyDay =
    historicalEnd && historicalEnd < Date.now() / 1000 - 86400
      ? String(Math.floor(historicalEnd / 86400))
      : '';
  const taskSync = useTaskSync(
    tab === 'task' && mode === 'api' && clusters.length > 0,
    cluster,
    pool,
    historyDay,
    reload,
  );
  const refreshTask = mode === 'api' && clusters.length ? taskSync.refresh : reload;
  const readJobList = mode === 'demo' || (tab === 'task' && clusters.length > 0);
  useEffect(() => {
    if (!readJobList) {
      setJobs([]);
      setListLoading(false);
      setJobsError('');
      return;
    }
    const controller = new AbortController();
    setListLoading(true);
    setDetailError('');
    setJobsError('');
    loadJobs(mode, controller.signal, tab === 'task' ? { job_type: 'ElasticJob' } : {})
      .then(({ items }) => {
        if (controller.signal.aborted) return;
        setJobs([...items]);
        setUid((previous) => previous || items[0]?.uid || '');
        setListLoading(false);
      })
      .catch((cause) => {
        if (!controller.signal.aborted) {
          setJobsError(errorMessage(cause, '作业列表暂不可用'));
          setListLoading(false);
        }
      });
    return () => controller.abort();
  }, [mode, refresh, tab, readJobList]);
  useEffect(() => {
    if (!needsScope) return;
    const controller = new AbortController();
    const filters = { job_type: 'ElasticJob', ...(cluster && { cluster }), resource_pool: pool };
    loadJobs(mode, controller.signal, filters)
      .then(({ items }) => {
        if (!controller.signal.aborted) setScoped({ key: scopeKey, items, error: '' });
      })
      .catch((cause) => {
        if (!controller.signal.aborted)
          setScoped({ key: scopeKey, items: [], error: errorMessage(cause, '作业列表暂不可用') });
      });
    return () => controller.abort();
  }, [needsScope, mode, cluster, pool, scopeKey, refresh]);
  useEffect(() => {
    if (tab !== 'task') return;
    if (!uid) {
      setDetailLoading(false);
      setData(null);
      setDetailError('');
      return;
    }
    const controller = new AbortController();
    setDetailLoading(true);
    setData(null);
    setDetailError('');
    loadDashboard(mode, uid, controller.signal)
      .then((result) => {
        if (controller.signal.aborted) return;
        setData(result);
        setSelected(result.events[0]?.id ?? '');
      })
      .catch((cause) => {
        if (!controller.signal.aborted) setDetailError(errorMessage(cause, '任务分析暂不可用'));
      })
      .finally(() => {
        if (!controller.signal.aborted) setDetailLoading(false);
      });
    return () => controller.abort();
  }, [mode, uid, refresh, tab]);
  const end = data?.jct.completed_at ?? data?.generated_at ?? 0;
  const from = range === 'all' ? 0 : end - Number(range) * 60;
  const events = data ? filteredEvents(data.events, filter, query, from) : [];
  const active = events.find((e) => e.id === selected) ?? events[0];
  const taskLoading = loading || (needsScope && scoped?.key !== scopeKey);
  const taskError = (!data && jobsError) || detailError || (needsScope && scoped?.error);
  return (
    <div className="shell">
      <Sidebar page={tab} ready={!!data && !taskLoading && !taskError} navigate={navigate} />
      <main id="top" className={tab === 'cluster' ? 'cluster-page' : 'task-page'}>
        <header>
          <div>
            <h1>
              弹性收益与事件{' '}
              {tab === 'task' && data && (
                <Badge tone={data.job.status === 'completed' ? 'green' : 'blue'}>
                  {data.job.status === 'completed' ? (
                    <>
                      <Check size={12} /> 已完成
                    </>
                  ) : data.job.status === 'running' ? (
                    '运行中'
                  ) : data.job.status === 'failed' ? (
                    '失败'
                  ) : data.job.status === 'cancelled' ? (
                    '已取消'
                  ) : (
                    '生命周期未知'
                  )}
                </Badge>
              )}
            </h1>
            <p>
              {tab === 'cluster' ? '集群收益总览' : (data?.job.name ?? '选择训练作业')}{' '}
              <span className="muted">/ {data?.job.namespace ?? 'Elastic training observability'}</span>
            </p>
          </div>
          <div className="header-right">
            <Badge tone={mode === 'demo' ? 'blue' : 'neutral'}>
              {mode === 'demo' ? '示例数据 · 非真实采集' : 'API 数据'}
            </Badge>
            <label className="mode-label">
              数据模式
              <select
                aria-label="数据模式"
                value={mode}
                onChange={(e) => {
                  setJobs([]);
                  setLinkedUid('');
                  setUid('');
                  setTaskCluster('');
                  setMode(e.target.value as Mode);
                }}
              >
                <option value="demo">演示模式</option>
                <option value="api">真实 API</option>
              </select>
            </label>
          </div>
        </header>
        {tab === 'cluster' ? (
          <ClusterOverview
            key={mode}
            mode={mode}
            options={options}
            filterError={filterError}
            jobs={masterJobs}
            loadingJobs={loading && !jobs.length && !jobsError}
            jobsFailed={!!jobsError}
            onRefresh={() => setRefresh((v) => v + 1)}
            onJob={(job) => {
              setLinkedUid(job.dlrover_uid ?? job.uid);
              setTaskCluster(job.cluster);
              setUid(job.dlrover_uid ?? job.uid);
              setRange('all');
              setFilter('all');
              setQuery('');
              navigate('task');
            }}
          />
        ) : (
          <>
            <div className="toolbar task-filters">
              <label>
                集群
                <select
                  value={cluster}
                  disabled={!clusters.length}
                  onChange={(e) => {
                    setLinkedUid('');
                    setTaskCluster(e.target.value);
                    setUid(uid);
                  }}
                >
                  <option value="">{clusters.length ? '全部集群' : filterError || '未配置集群'}</option>
                  {clusters.map((c) => (
                    <option key={c}>{c}</option>
                  ))}
                </select>
              </label>
              <label>
                作业
                <select
                  aria-label="作业"
                  value={uid}
                  onChange={(e) => {
                    setLinkedUid('');
                    setUid(e.target.value);
                  }}
                  disabled={!visibleJobs.length}
                >
                  {!visibleJobs.length && <option value="">暂无作业</option>}
                  {visibleJobs.map((j) => (
                    <option key={j.uid} value={j.uid}>
                      {j.name}
                    </option>
                  ))}
                </select>
              </label>
              <label>
                事件记录范围
                <select value={range} onChange={(e) => setRange(e.target.value)}>
                  <option value="all">全生命周期</option>
                  <option value="60">结束前 / 最近 1 小时</option>
                  <option value="10">结束前 / 最近 10 分钟</option>
                </select>
              </label>
              <span className="toolbar-note">时区 Asia/Shanghai</span>
              <button
                className="primary"
                onClick={refreshTask}
                disabled={loading || taskSync.status?.state === 'running'}
              >
                <RefreshCw size={15} className={loading ? 'spin' : ''} />
                刷新
              </button>
            </div>
            {mode === 'api' && taskSync.status && (
              <small className="task-sync-status" role="status">
                {taskSync.status.state === 'running'
                  ? '任务信息同步中 · '
                  : taskSync.status.state === 'failed'
                    ? (taskSync.status.error || '同步未完成') + '，保留已有数据 · '
                    : ''}
                最近成功同步：
                {taskSync.status.last_success_at ? dateTime(taskSync.status.last_success_at) : '暂无'}
              </small>
            )}
            {taskLoading ? (
              <div className="panel loading" role="status">
                <RefreshCw className="spin" />
                正在加载作业与收益数据…
              </div>
            ) : taskError ? (
              <div className="panel error" role="alert">
                <TriangleAlert />
                <h2>{taskError}</h2>
                <button onClick={() => setRefresh((v) => v + 1)}>重试</button>
              </div>
            ) : !data ? (
              <div className="panel empty">
                {filterError || (linkedUid ? '任务信息待同步' : '当前范围暂无 ElasticJob 任务')}
              </div>
            ) : (
              <>
                <TaskOverview data={data} />
                <div className="analysis-grid" id="analysis">
                  <section className="panel trend-panel">
                    <div className="section-heading">
                      <h2>弹性事件与训练趋势</h2>
                      <div className="legend">
                        <span className="purple-line" />
                        运行 Worker GPU 数 <span className="blue-line" />
                        吞吐 <Badge tone="blue">扩容</Badge>
                        <Badge tone="teal">缩容</Badge>
                        <Badge tone="red">失败</Badge>
                        <Badge>跳过</Badge>
                      </div>
                    </div>
                    <Trend
                      data={data}
                      events={data.events}
                      selected={active?.id ?? ''}
                      onSelect={(id) => {
                        if (!events.some((e) => e.id === id)) {
                          setFilter('all');
                          setQuery('');
                          setRange('all');
                        }
                        setSelected(id);
                      }}
                    />
                  </section>
                  <EventDetails key={active?.id} event={active} completedAt={data.jct.completed_at} />
                </div>
                <EventTable
                  events={events}
                  active={active}
                  filter={filter}
                  query={query}
                  setFilter={setFilter}
                  setQuery={setQuery}
                  setSelected={setSelected}
                />
                {data.missing_data.length > 0 && (
                  <div className="missing">
                    <Info size={16} />
                    <div>
                      <strong>数据完整性提示</strong>
                      <p>{data.missing_data.join(' · ')}</p>
                    </div>
                  </div>
                )}
                <footer>
                  <span>DLRover · Elastic Insights</span>
                  <span>
                    快照{' '}
                    {new Date(data.generated_at * 1000).toLocaleString('zh-CN', {
                      timeZone: 'Asia/Shanghai',
                    })}{' '}
                    · 收益非累计总账
                  </span>
                </footer>
              </>
            )}
          </>
        )}
      </main>
    </div>
  );
}
