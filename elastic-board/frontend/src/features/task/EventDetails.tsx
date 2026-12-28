import FormulaTip from '../../shared/FormulaTip';
import { useEffect, useId, useRef, useState } from 'react';
import { ChevronDown, CircleX, CircleMinus, ArrowDownToLine, CircleCheck } from 'lucide-react';
import { type ElasticEvent, clock, finite, fmt, gainValue, objectiveLabel } from '../../domain/dashboard';
import Badge from '../../shared/Badge';
import { execution, conclusion, typeLabel } from './eventLabels';

const recovery: Record<string, string> = {
  resources_restored: '资源已恢复 · 训练进度待确认',
  awaiting_progress: '控制已完成 · 训练进度待确认',
  workers_restarted: '训练进程已恢复',
  unverified: '训练进度未确认',
  timeout: '恢复确认超时',
  recovered: '已恢复',
  verified_by_exploration: '探索验证恢复',
  pending: '待恢复',
  not_started: '未执行',
  unknown: '未知',
};
const recoveryTone: Record<string, string> = {
  recovered: 'green',
  verified_by_exploration: 'green',
  workers_restarted: 'green',
  timeout: 'red',
};

export default function EventDetails({
  event: e,
  completedAt,
}: {
  event?: ElasticEvent;
  completedAt: number | null;
}) {
  return (
    <aside className="panel details">
      <div className="section-heading">
        <h2>事件详情 {e && <Badge tone="blue">{typeLabel[e.type]}</Badge>}</h2>
        <span className="subtle">{e?.id}</span>
      </div>
      {!e ? (
        <div className="empty">选择一条弹性事件查看详情</div>
      ) : (
        <>
          <dl className="event-facts">
            <dt>触发原因</dt>
            <dd>{e.trigger}</dd>
            <dt>计划 GPU</dt>
            <dd>
              {fmt(e.before_gpus)} → {fmt(e.target_gpus)}
            </dd>
            <dt>实际 GPU</dt>
            <dd>{fmt(e.actual_gpus)}</dd>
            <dt>执行结果</dt>
            <dd>
              <Badge
                tone={
                  e.execution_status === 'completed'
                    ? 'green'
                    : e.execution_status === 'failed'
                      ? 'red'
                      : 'neutral'
                }
              >
                {execution[e.execution_status]}
              </Badge>
            </dd>
            <dt>恢复状态</dt>
            <dd>
              <Badge tone={recoveryTone[e.recovery_status] ?? 'neutral'}>
                {recovery[e.recovery_status] ?? e.recovery_status}
              </Badge>
            </dd>
            <dt>评估结论</dt>
            <dd className="conclusion-actions">
              <Badge
                tone={
                  e.conclusion === 'accepted' || e.conclusion === 'prediction_passed' ? 'green' : 'neutral'
                }
              >
                {conclusion[e.conclusion]}
              </Badge>
              <EvidencePopover event={e} />
            </dd>
          </dl>
          <ol className="stage-list">
            {e.stages.map((s, i) => (
              <li key={`${s.at}-${i}`}>
                {/失败/.test(s.name) ? (
                  <CircleX size={16} className="stage-failed" />
                ) : /拒绝|跳过/.test(s.name) ? (
                  <CircleMinus size={16} className="stage-skipped" />
                ) : (
                  <CircleCheck size={16} />
                )}
                <time
                  title={
                    s.time_upper_bound
                      ? '旧版延迟上报，实际完成时间不晚于此刻。上报时间 ' + clock(s.reported_at)
                      : undefined
                  }
                >
                  {s.time_upper_bound ? '≤ ' : ''}
                  {clock(s.at)}
                </time>
                <span>{s.name}</span>
              </li>
            ))}
          </ol>
          <div className="finish-grid">
            <div>
              原预计完成<b>{clock(e.before_finish_at)}</b>
            </div>
            <div>
              新预计完成<b>{clock(e.after_finish_at)}</b>
            </div>
            <div>
              实际完成<b>{clock(completedAt)}</b>
            </div>
          </div>
          <div className="detail-reason">
            <ArrowDownToLine size={13} />
            {e.reason}
          </div>
        </>
      )}
    </aside>
  );
}

function EvidencePopover({ event }: { event: ElasticEvent }) {
  const id = useId();
  const trigger = useRef<HTMLButtonElement>(null);
  const panel = useRef<HTMLDivElement>(null);
  const [open, setOpen] = useState(false);

  function place() {
    if (!trigger.current || !panel.current) return;
    const anchor = trigger.current.getBoundingClientRect();
    const viewport = document.documentElement;
    const below = viewport.clientHeight - anchor.bottom - 16;
    const above = anchor.top - 16;
    const useAbove = below < panel.current.scrollHeight && above > below;
    const style = panel.current.style;
    style.maxHeight = Math.max(40, useAbove ? above : below) + 'px';
    style.left =
      Math.max(
        8,
        Math.min(
          anchor.right - panel.current.offsetWidth,
          viewport.clientWidth - panel.current.offsetWidth - 8,
        ),
      ) + 'px';
    style.top = (useAbove ? anchor.top - 6 - panel.current.offsetHeight : anchor.bottom + 6) + 'px';
  }

  useEffect(() => {
    if (!open) return;
    window.addEventListener('resize', place);
    window.addEventListener('scroll', place, true);
    return () => {
      window.removeEventListener('resize', place);
      window.removeEventListener('scroll', place, true);
    };
  }, [open]);

  return (
    <>
      <button
        type="button"
        ref={trigger}
        className="evidence-trigger"
        popoverTarget={id}
        aria-controls={id}
        aria-expanded={open}
      >
        评估依据 <ChevronDown size={12} aria-hidden="true" />
      </button>
      <div
        id={id}
        ref={panel}
        popover="auto"
        className="evidence-popover"
        role="region"
        aria-label="弹性收益评估证据"
        onToggle={(e) => {
          const visible = e.currentTarget.matches(':popover-open');
          setOpen(visible);
          if (visible) place();
        }}
      >
        <EvaluationEvidence event={event} />
      </div>
    </>
  );
}

function gainFormula(e: NonNullable<ElasticEvent['evaluation']>) {
  const trial = e.stage === 'exploration';
  switch (e.objective) {
    case 'time':
      return trial
        ? '（基线剩余时间 − 探索已耗时间 − 预计后续运行时间）÷ 基线剩余时间 × 100%'
        : '（基线剩余时间 − 调整后预计剩余时间）÷ 基线剩余时间 × 100%。调整后耗时含切换与重算。';
    case 'gpu_hours':
      return trial
        ? '（基线剩余卡时 − 探索已用卡时 − 预计后续卡时）÷ 基线剩余卡时 × 100%'
        : '（基线剩余卡时 − 候选方案预计卡时）÷ 基线剩余卡时 × 100%。候选卡时含调整开销。';
    case 'cluster_jct':
      return 'Σ[任务权重 ×（基线剩余时间 − 候选剩余时间）] ÷ Σ[任务权重 × 基线剩余时间] × 100%。包含当前任务和受影响任务。';
    case 'unknown':
      return '本次评估未记录判定目标，无法确定收益率公式。';
  }
}

function EvaluationEvidence({ event }: { event: ElasticEvent }) {
  const e = event.evaluation;
  const ratio = gainValue(e, 'gain_ratio');
  const threshold = e?.min_gain_ratio;
  const comparable = e?.objective !== 'unknown' && finite(ratio) && finite(threshold);
  const meetsThreshold = comparable && ratio > 0 && ratio >= threshold;
  const unit = e && e.work_unit !== 'unknown' ? e.work_unit + '/s' : '';
  return (
    <section className="event-evaluation">
      <h3>弹性收益评估证据</h3>
      {e ? (
        <dl>
          <dt>评估阶段</dt>
          <dd>{e.stage === 'prediction' ? '调整前预测' : '探索后估算'}</dd>
          <dt>判定指标</dt>
          <dd>{objectiveLabel[e.objective]}</dd>
          <dt className="rate-label">
            本次收益率 <FormulaTip label="查看本次收益率计算公式">{gainFormula(e)}</FormulaTip>
          </dt>
          <dd className="evidence-rate">{fmt(finite(ratio) ? ratio * 100 : null, '%', true)}</dd>
          <dt>最低收益率阈值</dt>
          <dd>{fmt(finite(threshold) ? threshold * 100 : null, '%')}</dd>
          <dt>收益门槛</dt>
          <dd>
            {comparable ? (
              <Badge tone={meetsThreshold ? 'green' : 'amber'}>{meetsThreshold ? '已达到' : '未达到'}</Badge>
            ) : (
              '证据不足'
            )}
          </dd>
          <dt>原配置吞吐</dt>
          <dd>{fmt(e.baseline_throughput, unit)}</dd>
          <dt>候选配置吞吐</dt>
          <dd>{fmt(e.candidate_throughput, unit)}</dd>
          <dt>观测窗口</dt>
          <dd>{fmt(e.windows, '个')}</dd>
          <dt>数据来源</dt>
          <dd>{{ mock: '模拟数据', http: 'HTTP 采集', unknown: '未知' }[e.data_source]}</dd>
        </dl>
      ) : (
        <p className="muted">该事件未记录收益评估证据</p>
      )}
    </section>
  );
}
