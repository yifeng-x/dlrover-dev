import { baselineSchema } from '../../schemas/cluster';
import { loadBaselines } from '../../api/baselines';
import { loadOverview } from '../../api/cluster';
import { errorMessage } from '../../api/http';
import { useEffect, useState, type ReactNode } from 'react';
import type { FilterOptions } from '../../schemas/filters';
import {
  Clock3,
  Cpu,
  Timer,
  Layers,
  TrendingUp,
  TrendingDown,
  Minus,
  Info,
  type LucideIcon,
} from 'lucide-react';
import { DEFAULT_POOL, type Mode } from '../../api/jobs';
import { demoDashboard } from '../../mocks/dashboard';
import { change } from './comparison';
import './overview.css';
import { dateTime, type Job } from '../../domain/dashboard';
import {
  type Snapshot,
  type TrendMarker,
  type EventRecord,
  type OverviewData,
  names,
  local,
  epoch,
  minutes,
  day,
  period,
} from './model';
import { demoEnd, demoQueueAt, exampleBaselines } from './demo';
import { gpuTip, MetricTip } from './MetricTip';
import { BaselineKindTip, CreateBaseline } from './CreateBaseline';
import { useActivity } from './useActivity';
import { GpuTrend, overlapNotice } from './GpuTrend';

function comparisonTone(delta: number | null, lower?: boolean) {
  if (delta === null || delta === 0 || lower === undefined) return 'steady';
  return delta < 0 === lower ? 'better' : 'worse';
}

function OverviewMetric({
  title,
  tip,
  icon: Icon,
  before,
  current,
  delta = null,
  deltaUnit = '%',
  lower,
  children,
}: {
  title: string;
  tip: Record<string, ReactNode>;
  icon: LucideIcon;
  before?: string;
  current: string;
  deltaUnit?: string;
  delta?: number | null;
  lower?: boolean;
  children?: ReactNode;
}) {
  const Trend = delta === null || delta === 0 ? Minus : delta > 0 ? TrendingUp : TrendingDown;
  const tone = comparisonTone(delta, lower);
  return (
    <section className="panel overview-metric">
      <h2>
        {title}
        <MetricTip title={title} sections={tip} />
        <span className="overview-metric-icon">
          <Icon size={18} aria-hidden="true" />
        </span>
      </h2>
      <div className="overview-metric-body">
        <div>
          <strong>{current}</strong>
          {before !== undefined && <p>基线 {before}</p>}
        </div>
        {delta !== null && (
          <div className={'overview-change ' + tone}>
            <span>
              <Trend size={16} aria-hidden="true" />
              {delta === 0 ? '与基线持平' : delta < 0 ? '较基线下降' : '较基线上升'}
            </span>
            <b>
              {Number(Math.abs(delta).toFixed(1))}
              {deltaUnit === '%' ? '%' : <small>{deltaUnit.trim()}</small>}
            </b>
          </div>
        )}
      </div>
      {children}
    </section>
  );
}

type Props = {
  mode: Mode;
  options: FilterOptions;
  filterError: string;
  jobs: Job[];
  loadingJobs: boolean;
  jobsFailed: boolean;
  onRefresh: () => void;
  onJob: (job: Job) => void;
};
export default function ClusterOverview({
  mode,
  options,
  filterError,
  jobs,
  loadingJobs,
  jobsFailed,
  onRefresh,
  onJob,
}: Props) {
  const demo = mode === 'demo';
  const [clusterChoice, setCluster] = useState('');
  const clusters = demo
    ? [...new Set(jobs.map((j) => j.cluster).filter(Boolean))]
    : options.map((o) => o.cluster);
  const cluster = clusters.includes(clusterChoice) ? clusterChoice : (clusters[0] ?? '');
  const pool = DEFAULT_POOL;
  const [now, setNow] = useState(() => (demo ? demoEnd : Math.floor(Date.now() / 1000)));
  const [range, setRange] = useState('24'),
    [from, setFrom] = useState(local(now - day)),
    [to, setTo] = useState(local(now));
  const [items, setItems] = useState<Snapshot[]>([]),
    [selected, setSelected] = useState(''),
    [open, setOpen] = useState(false);
  const [error, setError] = useState(''),
    [detail, setDetail] = useState(true),
    [filter, setFilter] = useState('all');
  const key = mode + ':baseline:' + JSON.stringify([cluster, pool]);
  const [kindChoice, setKindChoice] = useState<{ scope: string; kind: string } | null>(null);
  const kind =
    kindChoice?.scope === key
      ? kindChoice.kind
      : localStorage.getItem(key + ':kind') === 'enabled'
        ? 'enabled'
        : 'disabled';
  function chooseKind(value: string, scope = key) {
    localStorage.setItem(scope + ':kind', value);
    setKindChoice({ scope, kind: value });
  }
  const [refreshList, setRefreshList] = useState(0);
  const [loadingList, setLoadingList] = useState(false);
  const selectionKey = key + ':' + kind;
  useEffect(() => {
    const c = new AbortController();
    setItems([]);
    setSelected('');
    setError('');
    setLoadingList(!!cluster);
    function apply(rows: Snapshot[]) {
      if (c.signal.aborted) return;
      const sorted = rows
        .filter((b) => b.kind === kind && b.resource_pool === pool)
        .sort((a, b) => b.end - a.end || b.cutoff - a.cutoff || a.id.localeCompare(b.id));
      setItems(sorted);
      const saved =
        localStorage.getItem(selectionKey) ??
        localStorage.getItem(key) ??
        (!demo ? localStorage.getItem(key.slice(4)) : null);
      setSelected(sorted.find((b) => b.id === saved)?.id ?? sorted[0]?.id ?? '');
      setLoadingList(false);
    }
    function failed(cause?: unknown) {
      if (!c.signal.aborted) {
        setError(errorMessage(cause, '基线列表暂不可用'));
        setLoadingList(false);
      }
    }
    if (cluster && demo) {
      try {
        const prefix = mode + ':baseline:';
        const saved = Object.keys(localStorage)
          .filter((k) => k.startsWith(prefix) && k.endsWith(':items'))
          .filter((k) => JSON.parse(k.slice(prefix.length, -6))[0] === cluster)
          .flatMap((k) => baselineSchema.array().parse(JSON.parse(localStorage.getItem(k) ?? '[]')));
        apply([...saved, ...exampleBaselines(pool)]);
      } catch {
        failed();
      }
    }
    if (cluster && !demo) {
      const query = new URLSearchParams({ cluster, resource_pool: pool, kind });
      loadBaselines(query, c.signal).then(apply).catch(failed);
    }
    return () => c.abort();
  }, [cluster, pool, key, selectionKey, kind, now, demo, refreshList]);
  const start = range === 'custom' ? epoch(from) : now - Number(range) * 3600,
    end = range === 'custom' ? epoch(to) : now;
  const valid = Number.isFinite(start) && Number.isFinite(end) && start < end;
  const scoped = jobs.filter((j) => j.cluster === cluster);
  const demoRows = scoped.filter(
    (j) => j.submitted_at != null && j.submitted_at >= start && j.submitted_at < end,
  );
  const samples = demoRows.flatMap((j) =>
    j.status === 'completed' && j.actual_seconds != null ? [j.actual_seconds] : [],
  );
  const localMean = samples.length ? samples.reduce((a, b) => a + b, 0) / samples.length : null;
  const baseline = items.find((b) => b.id === selected),
    base = baseline?.metrics;
  const demoActivity = useActivity(mode, demo ? demoRows.map((j) => j.uid) : [], start, end);
  const scope = new URLSearchParams({
    cluster,
    resource_pool: pool,
    start: String(start),
    end: String(end),
  }).toString();
  const [response, setResponse] = useState<{ scope: string; data: OverviewData } | null>(null);
  const [overviewError, setOverviewError] = useState('');
  const [phase, setPhase] = useState<'loading' | 'ready' | 'error'>('loading');
  useEffect(() => {
    const controller = new AbortController();
    setResponse(null);
    setPhase('loading');
    if (!demo && cluster && valid) {
      loadOverview(scope, controller.signal)
        .then((data) => {
          if (!controller.signal.aborted) {
            setResponse({ scope, data });
            setPhase('ready');
          }
        })
        .catch((cause) => {
          if (controller.signal.aborted) return;
          setOverviewError(errorMessage(cause, '低开平台任务数据暂不可用'));
          setPhase('error');
        });
    }
    return () => controller.abort();
  }, [demo, cluster, scope, valid, now]);
  const remote = response?.scope === scope ? response.data : null;
  const rows = demo ? demoRows : (remote?.jobs ?? []);
  const mean = demo ? localMean : (remote?.metrics.mean_seconds ?? null);
  const activity = demo ? demoActivity : (remote?.activity ?? {});
  const markers: TrendMarker[] = [];
  function addScaling(job: string, events: EventRecord[]) {
    for (const e of events) {
      if (e.type === 'expand' || e.type === 'shrink') markers.push({ at: e.occurred_at, kind: e.type, job });
    }
  }
  if (demo) {
    for (const j of scoped)
      addScaling(
        j.name,
        demoDashboard(j.uid).events.filter((e) => e.execution_status === 'completed'),
      );
  } else {
    for (const [uid, a] of Object.entries(activity))
      addScaling(a?.name ?? uid, a?.scaling_records ?? a?.effective_records ?? []);
  }
  const activityLoading = (demo || !!remote) && rows.some((j) => !(j.uid in activity));
  const effective = rows.reduce((n, j) => n + (activity[j.uid]?.effective ?? 0), 0);
  const partial = rows.some((j) => !activity[j.uid]?.complete);
  const showDemo = demo && rows.length > 0;
  const gpu = showDemo ? 72 : (remote?.metrics.gpu_utilization ?? null),
    queue = showDemo ? 480 : (remote?.metrics.queue_p50_seconds ?? null);
  const overlap = baseline && overlapNotice({ start, end }, baseline);
  const currentQueue = demo && cluster && valid ? demoQueueAt(end) : remote?.metrics.queue;
  const delta = change(base?.mean_seconds ?? null, mean);
  function choose(id: string) {
    setSelected(id);
    localStorage.setItem(selectionKey, id);
  }
  const visible = rows.filter(
    (j) =>
      filter === 'all' ||
      (filter === 'adjusted'
        ? activity[j.uid]?.adjusted || activity[j.uid]?.failed_attempts
        : activity[j.uid]?.effective),
  );
  return (
    <div className="overview">
      <section className="cluster-filters">
        <label>
          集群
          <select
            value={cluster}
            disabled={!clusters.length}
            onChange={(e) => {
              setCluster(e.target.value);
            }}
          >
            {!clusters.length && <option value="">{filterError || '未配置集群'}</option>}
            {clusters.map((c) => (
              <option key={c}>{c}</option>
            ))}
          </select>
        </label>
        <div className="range-field" role="group" aria-label="时间范围">
          <span>时间范围</span>
          <div className="tabs">
            {[
              ['24', '最近24小时'],
              ['168', '最近7天'],
              ['custom', '自定义范围'],
            ].map(([k, v]) => (
              <button
                key={k}
                className={range === k ? 'selected' : ''}
                aria-pressed={range === k}
                onClick={() => setRange(k)}
              >
                {v}
              </button>
            ))}
          </div>
        </div>
        {range === 'custom' && (
          <div className="range-dates">
            <label>
              从
              <input
                aria-label="开始时间"
                type="datetime-local"
                value={from}
                onChange={(e) => setFrom(e.target.value)}
              />
            </label>
            <label>
              至
              <input
                aria-label="结束时间"
                type="datetime-local"
                value={to}
                onChange={(e) => setTo(e.target.value)}
              />
            </label>
          </div>
        )}
        <button
          className="primary"
          disabled={!valid || !cluster}
          onClick={() => {
            setNow(demo ? demoEnd : Math.floor(Date.now() / 1000));
            onRefresh();
          }}
        >
          查询
        </button>
      </section>
      {!valid && <p role="alert">结束时间须晚于开始时间</p>}
      <section className="comparison-strip">
        <div className="kind-caption">
          <label htmlFor="comparison-kind">对比基线类型</label>
          <BaselineKindTip comparison />
        </div>
        <select id="comparison-kind" value={kind} onChange={(e) => chooseKind(e.target.value)}>
          {Object.entries(names).map(([k, v]) => (
            <option key={k} value={k}>
              {v}
            </option>
          ))}
        </select>
        {items.length > 0 ? (
          <label>
            可选基线
            <select value={selected} onChange={(e) => choose(e.target.value)}>
              {items.map((b) => (
                <option key={b.id} value={b.id}>
                  {b.name} · {period(b.start, b.end)}
                </option>
              ))}
            </select>
          </label>
        ) : (
          <span role="status">
            {loadingList
              ? '正在加载基线…'
              : error ||
                (!cluster
                  ? filterError || '请先在 ConfigMap 中配置集群'
                  : '当前集群暂无此类型的基线，请创建基线。')}
          </span>
        )}
        {error && (
          <button type="button" onClick={() => setRefreshList((n) => n + 1)}>
            重试
          </button>
        )}
        {baseline && <span>基线周期 {period(baseline.start, baseline.end)}</span>}
        {valid && <span>当前周期 {period(start, end)}</span>}
        <button className="primary" aria-haspopup="dialog" disabled={!cluster} onClick={() => setOpen(true)}>
          创建基线
        </button>
      </section>
      {overlap && (
        <div className="gpu-overlap" role="status">
          <Info size={16} />
          {overlap}
        </div>
      )}
      <div className="overview-cards">
        <OverviewMetric
          title="平均 JCT"
          icon={Clock3}
          tip={{
            指标含义: '所选周期内完成且有有效时间记录的任务，从提交到完成的平均时长。',
            计算公式:
              '平均 JCT = 各有效样本的（完成时间 − 提交时间）之和 ÷ 有效样本数。较基线变化率 =（当前值 − 基线值）÷ 基线值 × 100%。',
            作用: '判断任务平均完成得是否更快。比较时可结合卡片下方的有效样本数。',
          }}
          before={minutes(base?.mean_seconds)}
          current={minutes(mean)}
          delta={delta}
          lower
        >
          <small>
            有效样本　当前 {demo ? samples.length : (remote?.metrics.measured_jobs ?? '—')}/
            {demo ? rows.length : (remote?.metrics.total_jobs ?? '—')} · 基线{' '}
            {base ? base.measured_jobs + '/' + base.total_jobs : '—'}
          </small>
        </OverviewMetric>
        <OverviewMetric
          title="GPU 平均使用率"
          icon={Cpu}
          tip={gpuTip}
          before={base?.gpu_utilization == null ? '—' : base.gpu_utilization + '%'}
          current={gpu == null ? '—' : gpu + '%'}
          deltaUnit=" 个百分点"
          delta={gpu != null && base?.gpu_utilization != null ? gpu - base.gpu_utilization : null}
          lower={false}
        >
          {remote?.metrics.gpu_source === 'mock' && <small>GPU 数据来源：模拟接口</small>}
        </OverviewMetric>
        <OverviewMetric
          title="排队时长 P50"
          icon={Timer}
          tip={{
            指标含义: '有有效排队记录的任务中，约一半任务的等待时间不超过该值。',
            计算公式: '单任务排队时长取平台累计排队秒数。P50 取有效时长的中位数，与基线的差值以分钟计。',
            作用: '判断典型任务能否更快开始运行。结合当前排队任务数，可观察积压情况。',
          }}
          before={minutes(base?.queue_p50_seconds)}
          current={minutes(queue)}
          deltaUnit=" 分钟"
          delta={
            queue != null && base?.queue_p50_seconds != null ? (queue - base.queue_p50_seconds) / 60 : null
          }
          lower
        />
        <OverviewMetric
          title="有效弹性总次数"
          icon={Layers}
          tip={{
            指标含义:
              '所选集群在周期内发生、执行完成且调整前收益评估通过或探索评估已采纳的 DLRover 弹性事件。',
            计算公式:
              '总次数 = 各任务的有效调整次数之和。一次调整的多个阶段合计 1 次。例如，同一任务先扩容、后缩容，两次调整均有效时计 2 次。记录不完整时只计已确认事件，无法确认时显示「—」。',
            作用: '了解有效调整的频次，并通过「查看有效任务」定位发生调整的任务。',
          }}
          current={
            !demo
              ? remote?.metrics.effective_events == null
                ? '—'
                : remote.metrics.effective_events + ' 次'
              : activityLoading || loadingJobs || jobsFailed || (partial && effective === 0)
                ? '—'
                : effective + ' 次'
          }
        >
          <button
            className="row-link"
            onClick={() => {
              setDetail(true);
              setFilter('effective');
              document.getElementById('overview-tasks')?.scrollIntoView({ block: 'nearest' });
            }}
          >
            查看有效任务 →
          </button>
        </OverviewMetric>
      </div>
      <div className="overview-trends">
        {valid ? (
          <GpuTrend
            demo={demo}
            current={{
              label: '当前周期',
              start,
              end,
              metrics: demo ? { gpu_utilization: gpu } : remote?.metrics,
              markers,
            }}
            baseline={
              baseline && {
                label: names[baseline.kind],
                start: baseline.start,
                end: baseline.end,
                metrics: baseline.metrics,
                markers: demo
                  ? markers
                  : (baseline.metrics.gpu_markers ?? (baseline.kind === 'disabled' ? [] : undefined)),
              }
            }
          />
        ) : (
          <section className="panel">请选择有效的时间范围</section>
        )}
        <section className="panel queue-details">
          <h2>集群排队详情</h2>
          <div className="queue-summary">
            <p className="muted queue-subtitle">
              {demo ? '周期结束时仍在排队的任务' : '按北京时间自然日统计'}
            </p>
            <div className="queue-legend">
              <span>对比基线</span>
              <span>当前周期</span>
            </div>
          </div>
          {(
            [
              ['jobs', '集群排队任务数', '个'],
              ['waitMinutes', '排队总时长', '分钟'],
              ['gpus', '排队等待总 GPU 数', '张'],
            ] as const
          ).map(([key, label, unit]) => {
            const previous =
              (demo || base?.queue_source === remote?.metrics.queue_source ? base?.queue?.[key] : null) ??
              null;
            const current = currentQueue?.[key] ?? null;
            const delta = change(previous, current);
            const maximum = Math.max(previous ?? 0, current ?? 0);
            return (
              <div className="queue-metric" key={key}>
                <div className="queue-metric-heading">
                  <strong>{label}</strong>
                  <span className={comparisonTone(delta, true)}>
                    {delta === null
                      ? '—'
                      : (delta < 0 ? '↘ ' : delta > 0 ? '↗ ' : '') + Math.abs(delta).toFixed(1) + '%'}
                  </span>
                </div>
                {(
                  [
                    ['对比基线', previous],
                    ['当前周期', current],
                  ] as const
                ).map(([period, value]) => (
                  <div
                    className="queue-bar-row"
                    key={period}
                    aria-label={period + '，' + label + '，' + (value == null ? '暂无数据' : value + unit)}
                  >
                    <div aria-hidden="true">
                      {value != null && (
                        <i style={{ width: (maximum ? (value / maximum) * 100 : 0) + '%' }} />
                      )}
                    </div>
                    <span>
                      {value == null
                        ? '—'
                        : value.toLocaleString('zh-CN', { maximumFractionDigits: 2 }) + ' ' + unit}
                    </span>
                  </div>
                ))}
              </div>
            );
          })}
        </section>
      </div>
      <section className="panel" id="overview-tasks">
        <div className="section-heading">
          <h2>任务明细</h2>
          {detail && (
            <div className="tabs" role="group" aria-label="任务明细筛选">
              {[
                ['all', '全部任务'],
                ['adjusted', '实际发生调整'],
                ['effective', '有效调整'],
              ].map(([k, v]) => (
                <button
                  key={k}
                  aria-pressed={filter === k}
                  className={filter === k ? 'selected' : ''}
                  onClick={() => setFilter(k)}
                >
                  {v}
                </button>
              ))}
            </div>
          )}
          <button className="row-link" aria-expanded={detail} onClick={() => setDetail(!detail)}>
            {detail ? '收起明细' : '查看任务明细'}
          </button>
        </div>
        {detail && (
          <div className="table-scroll">
            <table>
              <thead>
                <tr>
                  {['任务名', '任务类型', '弹性开关', '有效弹性记录', '实测 JCT', '操作'].map((v) => (
                    <th key={v}>{v}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {visible.map((j) => {
                  const a = activity[j.uid];
                  return (
                    <tr key={j.uid}>
                      <td>{j.name}</td>
                      <td>
                        {j.job_type === 'ElasticJob'
                          ? '弹性任务'
                          : j.job_type === 'Common'
                            ? '普通任务'
                            : '待确认'}
                      </td>
                      <td>
                        {j.elasticity_enabled == null ? '待确认' : j.elasticity_enabled ? '开启' : '关闭'}
                      </td>
                      <td>
                        {a?.effective_records?.length
                          ? a.effective_records.map((record) => (
                              <div key={record.id}>
                                {dateTime(record.occurred_at)} ·{' '}
                                {{ expand: '扩容', shrink: '缩容', other: '调整' }[record.type]}
                              </div>
                            ))
                          : a?.effective
                            ? '有效记录明细待补充'
                            : a || j.job_type === 'Common'
                              ? '暂无有效记录'
                              : demo && !(j.uid in activity)
                                ? '读取中…'
                                : '暂无关联记录'}
                      </td>
                      <td>{minutes(j.actual_seconds)}</td>
                      <td>
                        {j.job_type === 'ElasticJob' ? (
                          demo || j.dlrover_uid ? (
                            <button className="row-link" onClick={() => onJob(j)}>
                              弹性分析
                            </button>
                          ) : (
                            '任务信息待同步'
                          )
                        ) : (
                          '—'
                        )}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
            {!visible.length && (
              <p className="empty">
                {(demo ? loadingJobs || activityLoading : cluster && phase === 'loading')
                  ? '正在加载任务…'
                  : !demo && phase === 'error'
                    ? overviewError
                    : demo && jobsFailed
                      ? '作业列表暂不可用'
                      : '当前筛选下暂无任务'}
              </p>
            )}
          </div>
        )}
      </section>
      {open && cluster && (
        <CreateBaseline
          key={JSON.stringify([cluster, pool])}
          demo={demo}
          initialKind={kind}
          cluster={cluster}
          pool={pool}
          start={start}
          end={end}
          onClose={() => setOpen(false)}
          onSave={(b, savedCluster) => {
            const savedKey = mode + ':baseline:' + JSON.stringify([savedCluster, pool]);
            if (demo) {
              const previous = baselineSchema
                .array()
                .parse(JSON.parse(localStorage.getItem(savedKey + ':items') || '[]'));
              localStorage.setItem(
                savedKey + ':items',
                JSON.stringify([b, ...previous.filter((i) => i.id !== b.id)]),
              );
            }
            localStorage.setItem(savedKey + ':' + b.kind, b.id);
            setCluster(savedCluster);
            chooseKind(b.kind, savedKey);
            setRefreshList((n) => n + 1);
            setOpen(false);
          }}
        />
      )}
    </div>
  );
}
