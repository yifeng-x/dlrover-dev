import { useEffect, useId, useRef, useState } from 'react';
import FormulaTip from '../../shared/FormulaTip';
import { dateTime } from '../../domain/dashboard';
import { type Metrics, type TrendMarker, local, day, period } from './model';
import { gpuTip, MetricTip } from './MetricTip';

const markerStyles = {
  expand: { label: '弹性扩容', color: '#358744', stroke: '#358744', background: '#e8f4ea' },
  shrink: { label: '弹性缩容', color: '#99550f', stroke: '#efb867', background: '#fff0e0' },
};

const gpuAxisLevels = [1, 2, 5, 10, 15, 20, 25, 30, 40, 50, 60, 70, 80, 90, 100];

export function gpuAxisTicks(autoScale: boolean, ...visibleSeries: { value: number | null }[][]) {
  if (!autoScale) return [0, 25, 50, 75, 100];
  let peak = 0;
  for (const samples of visibleSeries) {
    for (const { value } of samples) {
      if (value !== null && Number.isFinite(value)) peak = Math.max(peak, value);
    }
  }
  const upper = gpuAxisLevels.find((level) => level >= peak * 1.15) ?? 100;
  return Array.from({ length: 6 }, (_, i) => (i * upper) / 5);
}

type GpuPeriod = {
  label: string;
  start: number;
  end: number;
  metrics?: Pick<Metrics, 'gpu_utilization' | 'gpu_series' | 'resource_series' | 'gpu_source'>;
  markers?: TrendMarker[];
};

export function overlapNotice(
  current: Pick<GpuPeriod, 'start' | 'end'>,
  baseline: Pick<GpuPeriod, 'start' | 'end'>,
) {
  const overlap = Math.min(current.end, baseline.end) - Math.max(current.start, baseline.start);
  if (!(overlap > 0)) return null;
  const percentage = (100 * overlap) / (current.end - current.start);
  return (
    '当前周期有 ' +
    (percentage < 0.01 ? '不足 0.01' : percentage.toFixed(2)) +
    '% 的时间与基线周期重叠，收益对比仅供参考。'
  );
}

function gpuSamples({ metrics }: GpuPeriod, demo: boolean) {
  const mean = metrics?.gpu_utilization;
  const series = demo
    ? Array.from({ length: 25 }, (_, i) => (mean == null ? null : mean + 4 * Math.sin((i * Math.PI) / 6)))
    : (metrics?.gpu_series ?? []);
  // Each real sample represents the left edge of a bucket in [start, end).
  return series.map((value, i) => {
    const fraction = i / (demo ? 24 : series.length);
    return { fraction, value, x: 50 + 600 * fraction };
  });
}

export function GpuTrend({
  current,
  baseline,
  demo = false,
}: {
  current: GpuPeriod;
  baseline?: GpuPeriod;
  demo?: boolean;
}) {
  const [showBaseline, setBaseline] = useState(true);
  const [showEvents, setEvents] = useState(true);
  const [autoScale, setAutoScale] = useState(true);
  const [showArea, setArea] = useState(true);
  const [unified, setUnified] = useState(true);
  const periods = showBaseline && baseline ? [current, baseline] : [current];
  const samples = periods.map((item) => gpuSamples(item, demo));
  const sharedTicks = unified ? gpuAxisTicks(autoScale, ...samples) : null;
  return (
    <section className="panel gpu-trend">
      <h2 className="gpu-trend-title">
        GPU 平均使用率趋势
        <MetricTip title="GPU 平均使用率趋势" sections={gpuTip} />
      </h2>
      <div className="gpu-controls">
        {baseline && (
          <label>
            <input type="checkbox" checked={showBaseline} onChange={(e) => setBaseline(e.target.checked)} />
            展示基线
          </label>
        )}
        <label>
          <input type="checkbox" checked={showEvents} onChange={(e) => setEvents(e.target.checked)} />
          弹性事件
        </label>
        <label>
          <input type="checkbox" checked={showArea} onChange={(e) => setArea(e.target.checked)} />
          面积填充
        </label>
        <div className="gpu-axis">
          <label>
            <input type="checkbox" checked={autoScale} onChange={(e) => setAutoScale(e.target.checked)} />
            纵轴自适应
          </label>
          <FormulaTip label="查看纵轴自适应说明">
            勾选后，纵轴从 0%
            开始，上限根据可见曲线的最大值自动调整。默认统一两张图的纵轴范围。取消勾选后，纵轴固定为 0～100%。
          </FormulaTip>
        </div>
        {periods.length > 1 && (
          <label>
            <input
              type="checkbox"
              disabled={!autoScale}
              checked={unified || !autoScale}
              onChange={(e) => setUnified(e.target.checked)}
            />
            统一纵轴
          </label>
        )}
      </div>
      {periods.map((item, i) => (
        <GpuPlot
          key={i}
          item={item}
          isBaseline={i === 1}
          demo={demo}
          points={samples[i]}
          yTicks={sharedTicks ?? gpuAxisTicks(autoScale, samples[i])}
          showEvents={showEvents}
          showArea={showArea}
        />
      ))}
    </section>
  );
}

function GpuPlot({
  item,
  isBaseline,
  demo,
  points,
  yTicks,
  showEvents,
  showArea,
}: {
  item: GpuPeriod;
  isBaseline: boolean;
  demo: boolean;
  points: ReturnType<typeof gpuSamples>;
  yTicks: number[];
  showEvents: boolean;
  showArea: boolean;
}) {
  const { start, end, label, metrics, markers } = item;
  const duration = end - start;
  const color = isBaseline ? 'var(--gpu-baseline)' : '#176afa';
  const mockLabel = demo ? '示意' : metrics?.gpu_source === 'mock' ? '模拟数据' : '';
  const gradient = useId();
  const panelRef = useRef<HTMLDivElement>(null);
  const [chartWidth, setChartWidth] = useState(675);
  useEffect(() => {
    const panel = panelRef.current;
    if (!panel) return;
    const observer = new ResizeObserver(([entry]) => setChartWidth(entry.contentRect.width));
    observer.observe(panel);
    return () => observer.disconnect();
  }, []);
  const [hover, setHover] = useState<{ index: number; x: number; y: number } | null>(null);
  const yMax = yTicks[yTicks.length - 1];
  const y = (value: number) => 132 - (112 * value) / yMax;
  const curve = points
    .map((p, i) =>
      p.value === null ? '' : (points[i - 1]?.value == null ? 'M' : 'L') + p.x + ',' + y(p.value),
    )
    .join(' ');
  const area: string[] = [];
  let segment: string[] = [];
  let firstX = 0,
    lastX = 0;
  function closeSegment() {
    if (segment.length) area.push(segment.join(' '), `L${lastX},132 L${firstX},132 Z`);
    segment = [];
  }
  for (const sample of points) {
    if (sample.value === null) {
      closeSegment();
      continue;
    }
    lastX = sample.x;
    if (!segment.length) firstX = lastX;
    segment.push(`${segment.length ? 'L' : 'M'}${lastX},${y(sample.value)}`);
  }
  closeSegment();
  const labels = [-Infinity, -Infinity];
  const annotations = (showEvents ? (markers ?? []) : [])
    .filter((m) => m.at >= start && m.at < end)
    .sort((a, b) => a.at - b.at)
    .map((marker) => {
      const fraction = (marker.at - start) / duration;
      const x = 50 + fraction * 600;
      const labelX = Math.max(52, Math.min(642, x));
      const lane = labels.findIndex((right) => right + 58 <= labelX);
      if (lane >= 0) labels[lane] = labelX;
      const index = Math.floor(fraction * (demo ? 24 : points.length));
      const sample = points[index];
      const next = points[index + 1];
      let value = sample?.value ?? null;
      if (value !== null && sample.fraction < fraction) {
        value =
          next?.value != null
            ? value +
              ((next.value - value) * (fraction - sample.fraction)) / (next.fraction - sample.fraction)
            : null;
      }
      return { marker, x, labelX, lane, value };
    });
  const active = hover ? points[hover.index] : null;
  const days = duration / day;
  const divisions = days >= 2 ? Math.min(7, Math.floor(days)) : 4;
  const showYear = days >= 2 && local(start).slice(0, 4) !== local(end).slice(0, 4);
  const plotWidth = (Math.min(chartWidth, 675) * 600) / 675;
  const labelWidth = showYear ? 112 : duration < 240 ? 94 : 78;
  const angled = plotWidth / divisions < labelWidth + 16;
  const spacing = angled ? labelWidth * 0.87 + 12 : labelWidth + 16;
  const tickIntervals = Math.max(1, Math.min(divisions, Math.floor(plotWidth / spacing)));
  const labelY = angled ? 147 + labelWidth * 0.25 : 151;
  const resources = demo
    ? { total_gpus: 64, allocated_gpus: 48, running_jobs: 6, queued_jobs: 2 }
    : hover
      ? metrics?.resource_series?.[hover.index]
      : undefined;
  const resourceRows = [
    ['集群 GPU 总数', resources?.total_gpus, '卡'],
    ['已分配 GPU 数量', resources?.allocated_gpus, '卡'],
    ['运行中任务', resources?.running_jobs, '个'],
    ['排队中任务', resources?.queued_jobs, '个'],
  ] as const;
  const tipWidth = Math.min(262, chartWidth);
  const tipLeft =
    hover && hover.x + 12 + tipWidth <= chartWidth
      ? hover.x + 12
      : Math.max(0, (hover?.x ?? 0) - tipWidth - 12);
  const percent = (value: number | null) => (value === null ? '—' : value.toFixed(2) + '%');
  return (
    <div ref={panelRef} className="gpu-period">
      <div className="gpu-period-heading">
        <strong style={{ color }}>● {label}</strong>
        <span>{period(start, end)}</span>
        {mockLabel && <small className="badge blue">{mockLabel}</small>}
        <b>平均 {percent(metrics?.gpu_utilization ?? null)}</b>
      </div>
      {showEvents && !markers && <small className="muted">此基线快照未保存弹性事件明细</small>}
      {!points.some((p) => p.value !== null) ? (
        <p className="trend-empty">{label}暂无 GPU 平均使用率采样</p>
      ) : (
        <div className="gpu-plot">
          <svg
            viewBox={`0 -30 675 ${30 + (angled ? Math.ceil(labelY + labelWidth * 0.25 + 12) : 162)}`}
            role="img"
            aria-label={`${label} GPU 平均使用率，纵轴 0～${yMax}%`}
          >
            {yTicks.map((n) => (
              <g key={n}>
                <text x="42" y={y(n) + 4} textAnchor="end">
                  {n}%
                </text>
                <path
                  d={`M50 ${y(n)}h600`}
                  stroke="#dce2e8"
                  strokeDasharray="1 4"
                  strokeLinecap="round"
                  vectorEffect="non-scaling-stroke"
                />
              </g>
            ))}
            {showArea && (
              <>
                <defs>
                  <linearGradient id={gradient} x2="0" y2="1">
                    <stop stopColor={color} stopOpacity=".22" />
                    <stop offset="1" stopColor={color} stopOpacity=".02" />
                  </linearGradient>
                </defs>
                <path d={area.join(' ')} fill={`url(#${gradient})`} />
              </>
            )}
            <path
              d={curve}
              stroke={color}
              fill="none"
              strokeWidth="2"
              vectorEffect="non-scaling-stroke"
              strokeLinejoin="round"
            />
            {points.map(
              (p, i) =>
                p.value !== null &&
                points[i - 1]?.value == null &&
                points[i + 1]?.value == null && (
                  <circle
                    key={i}
                    cx={p.x}
                    cy={y(p.value)}
                    r="2.7"
                    fill="white"
                    strokeWidth="1.5"
                    stroke={color}
                  />
                ),
            )}
            {Array.from({ length: tickIntervals + 1 }, (_, i) => {
              const fraction = i / tickIntervals;
              const at = start + duration * fraction;
              const stamp = local(at);
              const date = stamp.slice(showYear ? 0 : 5, 10);
              const time = duration < 240 ? dateTime(at).split(' ').pop() : stamp.slice(11);
              const tickX = 50 + 600 * fraction;
              const labelX = Math.max(labelWidth / 2, Math.min(675 - labelWidth / 2, tickX));
              return (
                <g key={i}>
                  <line
                    x1={tickX}
                    x2={tickX}
                    y1="132"
                    y2="138"
                    stroke="#8796aa"
                    vectorEffect="non-scaling-stroke"
                  />
                  <text
                    x={labelX}
                    y={labelY}
                    textAnchor="middle"
                    transform={angled ? `rotate(-30 ${labelX} ${labelY})` : undefined}
                  >
                    {date + ' ' + time}
                  </text>
                </g>
              );
            })}
            <rect
              x="50"
              y="20"
              width="600"
              height="112"
              fill="transparent"
              style={{ cursor: 'crosshair' }}
              onPointerMove={(event) => {
                const bounds = event.currentTarget.getBoundingClientRect();
                const fraction = Math.max(0, Math.min(1, (event.clientX - bounds.left) / bounds.width));
                setHover({
                  index: points.reduce(
                    (nearest, p, i) =>
                      Math.abs(p.fraction - fraction) < Math.abs(points[nearest].fraction - fraction)
                        ? i
                        : nearest,
                    0,
                  ),
                  x: event.clientX - event.currentTarget.ownerSVGElement!.getBoundingClientRect().left,
                  y: event.clientY - event.currentTarget.ownerSVGElement!.getBoundingClientRect().top,
                });
              }}
              onPointerLeave={() => setHover(null)}
              onPointerCancel={() => setHover(null)}
            />
            {annotations.map(({ marker, x, labelX, lane, value }, i) => {
              const { color, stroke, background, label } = markerStyles[marker.kind];
              const top = lane === 0 ? -25 : -4;
              return (
                <g key={i} onPointerEnter={() => setHover(null)}>
                  <title>{dateTime(marker.at) + ' · ' + marker.job + ' · ' + label}</title>
                  <line
                    x1={x}
                    x2={x}
                    y1={lane < 0 ? 20 : top + 18}
                    y2="132"
                    stroke={stroke}
                    strokeDasharray="4 4"
                  />
                  {value !== null && <circle cx={x} cy={y(value)} r="3.6" fill={color} stroke="white" />}
                  {lane >= 0 && (
                    <g transform={`translate(${labelX} ${top})`}>
                      <rect x="-26" width="52" height="18" rx="4" fill={background} />
                      <text textAnchor="middle" y="13" fill={color}>
                        {label}
                      </text>
                    </g>
                  )}
                </g>
              );
            })}
            {active && hover && (
              <g pointerEvents="none">
                <line
                  x1={active.x}
                  x2={active.x}
                  y1="20"
                  y2="132"
                  stroke="#263442"
                  strokeWidth="1.5"
                  vectorEffect="non-scaling-stroke"
                />
                {active.value !== null && (
                  <circle cx={active.x} cy={y(active.value)} r="3.5" fill={color} stroke="white" />
                )}
              </g>
            )}
          </svg>
          {active && hover && (
            <div
              className="gpu-tooltip"
              role="tooltip"
              style={{ width: tipWidth, left: tipLeft, top: Math.max(0, hover.y - 60) }}
            >
              <div className="gpu-tooltip-heading">
                <strong>{dateTime(start + duration * active.fraction)}</strong>
                {mockLabel && <small>{mockLabel}</small>}
              </div>
              <dl>
                <dt className={isBaseline ? 'gpu-baseline-label' : 'gpu-current-label'}>
                  {label} GPU 使用率
                </dt>
                <dd>
                  <strong>{percent(active.value)}</strong>
                </dd>
              </dl>
              <dl>
                {resourceRows.map(([label, count, unit]) => (
                  <div className="gpu-resource-row" key={label}>
                    <dt>{label}</dt>
                    <dd>{count == null ? '暂无数据' : count + ' ' + unit}</dd>
                  </div>
                ))}
              </dl>
            </div>
          )}
        </div>
      )}
    </div>
  );
}
