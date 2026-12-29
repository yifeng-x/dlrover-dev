import { submitBaseline } from '../../api/baselines';
import { useEffect, useRef, useState } from 'react';
import FormulaTip from '../../shared/FormulaTip';
import { X, RefreshCw, Info } from 'lucide-react';
import { RequestError } from '../../api/http';
import { type Snapshot, names, local, epoch, minuteValue, minutes } from './model';
import { exampleBaselines, demoPreview } from './demo';

export function BaselineKindTip({ comparison = false }: { comparison?: boolean }) {
  return (
    <FormulaTip label={comparison ? '查看对比基线说明' : '查看基线类型说明'}>
      {comparison && <span>先选类型，再选择同一集群中保存的基线。基线周期可以早于当前分析周期。</span>}
      <span>
        <b>非弹性基线</b>　允许普通任务及明确关闭弹性的
        ElasticJob；周期内有调整执行记录或开关待确认时无法创建。
      </span>
      <span>
        <b>弹性基线</b>　周期内至少有一个任务明确开启弹性。开启后未触发调整的任务也计入该策略周期。
      </span>
    </FormulaTip>
  );
}

export function CreateBaseline({
  demo,
  cluster,
  pool,
  start,
  end,
  initialKind,
  onClose,
  onSave,
}: {
  initialKind: string;
  demo: boolean;
  cluster: string;
  pool: string;
  start: number;
  end: number;
  onClose: () => void;
  onSave: (s: Snapshot, cluster: string) => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    const node = dialog.current!;
    node.showModal();
    return () => node.close();
  }, []);
  const [name, setName] = useState(''),
    [kind, setKind] = useState(initialKind),
    [strategy, setStrategy] = useState('');
  const example = demo ? exampleBaselines(pool).find((b) => b.kind === kind) : undefined;
  const [from, setFrom] = useState(
    example ? local(example.start) : Number.isFinite(start) ? local(start) : '',
  );
  const [to, setTo] = useState(example ? local(example.end) : Number.isFinite(end) ? local(end) : '');
  const [confirmed, setConfirmed] = useState(false);
  const [preview, setPreview] = useState<Snapshot | null>(null),
    [error, setError] = useState(''),
    [busy, setBusy] = useState(false);

  const examplePeriod = example && example.start === epoch(from) && example.end === epoch(to);
  function changeKind(value: string) {
    if (examplePeriod) {
      const next = exampleBaselines(pool).find((b) => b.kind === value);
      if (next) {
        setFrom(local(next.start));
        setTo(local(next.end));
      }
    }
    setKind(value);
    setConfirmed(false);
  }

  async function submit(save: boolean) {
    setBusy(true);
    setError('');
    try {
      const form = {
        cluster,
        resource_pool: pool,
        name: name.trim(),
        kind,
        strategy: strategy.trim(),
        confirmed,
        start: epoch(from),
        end: epoch(to),
      };
      if (!(form.start < form.end)) {
        setError('周期结束时间须晚于开始时间');
        return;
      }
      if (!form.name) {
        setError('请输入基线名称');
        return;
      }
      if (kind === 'enabled' && !form.strategy) {
        setError('请输入策略版本');
        return;
      }
      if (save && !preview) return;
      let result: Snapshot;
      if (demo) {
        result = save ? preview! : demoPreview(form);
      } else {
        result = await submitBaseline(save ? '' : '/preview', {
          ...form,
          preview_id: save ? preview?.id : undefined,
          preview_cutoff: save ? preview?.cutoff : undefined,
        });
      }
      if (save) onSave(result, cluster);
      else setPreview(result);
    } catch (e) {
      const hint = e instanceof RequestError ? e.hint : undefined;
      setError(
        hint ||
          (demo && e instanceof Error && !(e instanceof DOMException)
            ? e.message
            : save
              ? '基线未保存，请重试'
              : '预览暂不可用，请重试'),
      );
      if (!save || (e instanceof RequestError && (e.status === 409 || e.code === 'INVALID_BASELINE'))) {
        setPreview(null);
      }
    } finally {
      setBusy(false);
    }
  }
  return (
    <dialog
      ref={dialog}
      className="baseline-drawer create-baseline"
      aria-labelledby="baseline-heading"
      onCancel={(e) => {
        e.preventDefault();
        if (!busy) onClose();
      }}
    >
      <div className="baseline-drawer-heading">
        <h2 id="baseline-heading">创建对比基线 {demo && <span className="badge blue">示例数据</span>}</h2>
        <button
          type="button"
          className="drawer-close"
          disabled={busy}
          onClick={onClose}
          aria-label="关闭创建基线抽屉"
        >
          <X size={18} strokeWidth={1.7} aria-hidden="true" />
        </button>
      </div>
      <p>
        {cluster}
        {demo ? ' · 演示基线仅保存在当前浏览器' : ''}
      </p>
      <form
        onChange={() => {
          setPreview(null);
          setError('');
        }}
        onSubmit={(e) => {
          e.preventDefault();
          void submit(false);
        }}
      >
        <fieldset disabled={busy}>
          <legend>基线设置</legend>
          <label>
            基线名称
            <input
              required
              maxLength={512}
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder="例如 A100 关闭弹性对照测试"
            />
          </label>
          <div className="drawer-kind">
            <div className="kind-caption">
              <label htmlFor="drawer-kind">基线类型</label>
              <BaselineKindTip />
            </div>
            <select id="drawer-kind" value={kind} onChange={(e) => changeKind(e.target.value)}>
              {Object.entries(names).map(([k, v]) => (
                <option key={k} value={k}>
                  {v}
                </option>
              ))}
            </select>
          </div>
          {kind === 'enabled' && (
            <label>
              策略版本
              <input required value={strategy} onChange={(e) => setStrategy(e.target.value)} />
            </label>
          )}
          <label>
            周期开始（北京时间）
            <input required type="datetime-local" value={from} onChange={(e) => setFrom(e.target.value)} />
          </label>
          <label>
            周期结束（不含）
            <input required type="datetime-local" value={to} onChange={(e) => setTo(e.target.value)} />
          </label>
          <label>
            <input
              type="checkbox"
              required
              checked={confirmed}
              onChange={(e) => setConfirmed(e.target.checked)}
            />
            人工确认该周期内全池{kind === 'disabled' ? '关闭弹性' : '使用所填弹性策略'}
          </label>
        </fieldset>
        <section className="snapshot-preview" aria-labelledby="snapshot-heading">
          <div className="snapshot-heading">
            <h3 id="snapshot-heading">指标快照预览</h3>
            {preview && (
              <small title="北京时间">统计截止 {local(preview.cutoff).slice(5).replace('T', ' ')}</small>
            )}
            <button type="submit" disabled={busy}>
              <RefreshCw size={14} />
              {preview ? '重新计算' : '计算预览'}
            </button>
          </div>
          {preview && (
            <>
              <div className="snapshot-grid">
                {[
                  [
                    '平均 JCT',
                    preview.metrics.mean_seconds == null ? null : minuteValue(preview.metrics.mean_seconds),
                    '分钟',
                  ],
                  [
                    preview.metrics.gpu_source === 'mock' ? 'GPU 平均使用率（模拟）' : 'GPU 平均使用率',
                    preview.metrics.gpu_utilization,
                    '%',
                  ],
                  [
                    '排队时长 P50',
                    preview.metrics.queue_p50_seconds == null
                      ? null
                      : minuteValue(preview.metrics.queue_p50_seconds),
                    '分钟',
                  ],
                  ['有效弹性总次数', preview.metrics.effective_events, '次'],
                ].map(([label, value, unit]) => (
                  <div key={label}>
                    <span>{label}</span>
                    <strong>
                      {value ?? '—'} {value != null && <em>{unit}</em>}
                    </strong>
                  </div>
                ))}
              </div>
              <dl className="snapshot-summary">
                <div>
                  <dt>有效完成任务</dt>
                  <dd>
                    {preview.metrics.measured_jobs} / {preview.metrics.total_jobs}
                  </dd>
                </div>
                <div>
                  <dt>GPU 监控覆盖率</dt>
                  <dd>{preview.metrics.gpu_coverage == null ? '—' : preview.metrics.gpu_coverage + '%'}</dd>
                </div>
                <div>
                  <dt>JCT P50 / P95</dt>
                  <dd>
                    {preview.metrics.p50_seconds == null ? '—' : minuteValue(preview.metrics.p50_seconds)} /{' '}
                    {minutes(preview.metrics.p95_seconds)}
                  </dd>
                </div>
              </dl>
              <div className="snapshot-note">
                <Info size={15} />
                保存后固定本次指标与样本量，可在同一集群复用。
              </div>
            </>
          )}
        </section>
      </form>
      {error && (
        <p role="alert" className="error">
          {error}
        </p>
      )}
      <footer>
        <button disabled={busy} onClick={onClose}>
          取消
        </button>
        <button className="primary" disabled={!preview || busy} onClick={() => submit(true)}>
          保存并设为当前对比基线
        </button>
      </footer>
    </dialog>
  );
}
