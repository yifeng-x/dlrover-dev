import FormulaTip from '../../shared/FormulaTip';
import { type ReactNode } from 'react';
import { TrendingUp, Clock3, Info, Layers, Timer } from 'lucide-react';
import {
  type Dashboard,
  clock,
  finite,
  fmt,
  jctValues,
  elapsedJct,
  isEffectiveEvent,
  dateTime,
} from '../../domain/dashboard';
import BaselineEstimate from './BaselineEstimate';

function Metric({
  title,
  titleTip,
  value,
  hint,
  icon,
  action,
  tone = 'blue',
}: {
  title: string;
  titleTip?: ReactNode;
  value: string;
  hint?: ReactNode;
  action?: ReactNode;
  icon: ReactNode;
  tone?: string;
}) {
  return (
    <div className="metric">
      <span
        className={`metric-icon ${(title.includes('时间') && !title.includes('收益率')) || title.includes('基线 JCT') ? 'blue' : tone}`}
      >
        {icon}
      </span>
      <div>
        <div className="metric-title">
          {title} {titleTip}
        </div>
        <div className={`metric-value ${tone}`}>{value}</div>
        {hint && <div className="muted metric-hint">{hint}</div>}
        {action}
      </div>
    </div>
  );
}
function gainTone(v: number | null) {
  return finite(v) ? (v < 0 ? 'amber' : v > 0 ? 'green' : 'neutral') : 'neutral';
}
function minutes(v: number | null) {
  return finite(v) ? v / 60 : null;
}

export default function TaskOverview({ data }: { data: Dashboard }) {
  const { actual, baseline, ratio } = jctValues(data);
  const running = data.job.status === 'running';
  const component = data.job.timing_source === 'component';
  const { jct, summary } = data;
  const effective = data.events.filter(isEffectiveEvent).length;
  const effectiveValue = summary.complete || data.events.length > 0 ? fmt(effective, '次') : '—';
  const source = jct.baseline_source;
  return (
    <section className="panel" id="jct">
      <div className="section-heading">
        <h2>任务运行概览</h2>
        <span className="subtle">{component ? '组件生命周期观测' : '任务级收益 · 含排队时间'}</span>
      </div>
      <div className={'metrics-grid task-overview-grid' + (running ? ' running' : '')}>
        <Metric
          icon={<Clock3 />}
          title="基线 JCT"
          value={fmt(minutes(baseline), '分钟')}
          tone="neutral"
          action={
            <div className="baseline-meta">
              <span>
                {source === 'control_run'
                  ? '相对对照运行'
                  : source === 'estimate'
                    ? '相对估算基线'
                    : '基线待补充'}
              </span>
              {source === 'estimate' && jct.baseline_basis && <BaselineEstimate jct={jct} />}
            </div>
          }
        />
        {running && (
          <Metric
            icon={<Timer />}
            title="运行耗时"
            value={fmt(minutes(elapsedJct(data)), '分钟')}
            hint={component ? '组件创建至本次刷新' : '提交至本次刷新'}
          />
        )}
        <Metric
          icon={<Clock3 />}
          title={component ? '组件观测耗时' : '实测 JCT'}
          titleTip={
            <FormulaTip label="查看 JCT 含义和计算公式">
              {component ? (
                <span>从 ElasticJob 创建到组件确认完成的时间。</span>
              ) : (
                <>
                  <span>
                    JCT（Job Completion Time，作业完成时长）指作业从提交到完成的总耗时，包含排队时间。
                  </span>
                  <span>实测 JCT = 实际完成时间 − 提交时间</span>
                </>
              )}
            </FormulaTip>
          }
          value={fmt(minutes(actual), '分钟')}
          hint={running ? '待完成' : undefined}
          action={
            <dl className="task-jct-times">
              <dt>{component ? '组件创建时间' : '提交时间'}</dt>
              <dd>{dateTime(jct.submitted_at)}</dd>
              <dt>{component ? '组件完成时间' : '实际完成时间'}</dt>
              <dd>{dateTime(data.job.status === 'completed' ? jct.completed_at : null)}</dd>
              {data.job.platform_type === 'low_code' && data.job.queue_seconds !== undefined && (
                <>
                  <dt>累计排队时间</dt>
                  <dd>{fmt(data.job.queue_seconds, '秒')}</dd>
                </>
              )}
            </dl>
          }
        />
        <div className="metric">
          <span className={'metric-icon ' + gainTone(ratio)}>
            <TrendingUp />
          </span>
          <div className="metric-title">
            JCT 改善率{' '}
            <FormulaTip label="查看 JCT 改善率计算公式">
              JCT 改善率 =（基线 JCT − 实测 JCT）÷ 基线 JCT × 100%
            </FormulaTip>
          </div>
          <div className={'metric-value ' + gainTone(ratio)}>
            {fmt(!component && finite(ratio) ? ratio * 100 : null, '%', true)}
          </div>
        </div>
        <Metric
          icon={<Layers />}
          title="有效弹性次数"
          value={effectiveValue}
          hint={
            summary.complete ? '执行完成且评估通过或已采纳' : '按已记录事件统计 · 执行完成且评估通过或已采纳'
          }
        />
      </div>
      <div className="footnote">
        <Info size={14} />
        基线冻结于 {clock(jct.baseline_frozen_at)} · 来源：{jct.baseline_description}
      </div>
    </section>
  );
}
