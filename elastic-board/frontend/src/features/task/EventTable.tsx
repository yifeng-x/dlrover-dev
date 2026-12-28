import { Info, Search } from 'lucide-react';
import { type ElasticEvent, clock, fmt } from '../../domain/dashboard';
import Badge from '../../shared/Badge';
import { execution, conclusion, typeLabel } from './eventLabels';

type Props = {
  events: ElasticEvent[];
  active?: ElasticEvent;
  filter: string;
  query: string;
  setFilter: (filter: string) => void;
  setQuery: (query: string) => void;
  setSelected: (id: string) => void;
};

export default function EventTable({
  events,
  active,
  filter,
  query,
  setFilter,
  setQuery,
  setSelected,
}: Props) {
  return (
    <section className="panel events-panel" id="events">
      <div className="section-heading event-heading">
        <h2>
          弹性事件记录 <span className="count">{events.length}</span>
        </h2>
        <div className="tabs" role="group" aria-label="事件类型筛选">
          {[
            ['all', '全部'],
            ['expand', '扩容'],
            ['shrink', '缩容'],
            ['failed', '失败'],
            ['skipped', '已跳过'],
          ].map(([key, label]) => (
            <button
              key={key}
              aria-pressed={filter === key}
              className={filter === key ? 'selected' : ''}
              onClick={() => setFilter(key)}
            >
              {label}
            </button>
          ))}
        </div>
        <label className="search">
          <Search size={15} />
          <input
            aria-label="搜索事件"
            placeholder="搜索事件、计划或原因"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
          />
        </label>
      </div>
      <div className="table-scroll">
        <table>
          <thead>
            <tr>
              {['时间', '类型', 'GPU 变化（计划）', '执行状态', '中断耗时', '评估结论'].map((t) => (
                <th key={t}>{t}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {events.map((e) => (
              <tr key={e.id} className={active?.id === e.id ? 'highlight' : ''}>
                <td>
                  <button
                    className="row-link"
                    onClick={() => setSelected(e.id)}
                    aria-label={`查看事件 ${e.id}`}
                  >
                    {clock(e.occurred_at)}
                  </button>
                  <small>{e.id}</small>
                </td>
                <td>
                  <Badge tone={e.type === 'shrink' ? 'teal' : 'blue'}>{typeLabel[e.type]}</Badge>
                </td>
                <td>
                  {fmt(e.before_gpus)} → {fmt(e.target_gpus)}
                </td>
                <td>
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
                </td>
                <td>
                  {fmt(e.interruption_seconds, 's')}
                  {e.interruption_basis && (
                    <small>
                      {
                        {
                          control_estimate: '控制阶段估算',
                          worker_processes: '至进程启动',
                          training_progress: '至进度确认',
                        }[e.interruption_basis]
                      }
                    </small>
                  )}
                </td>
                <td>
                  <Badge
                    tone={
                      e.conclusion === 'accepted' || e.conclusion === 'prediction_passed'
                        ? 'green'
                        : 'neutral'
                    }
                  >
                    {conclusion[e.conclusion]}
                  </Badge>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
        {!events.length && <div className="empty">没有符合筛选条件的事件</div>}
      </div>
      <div className="footnote">
        <Info size={14} />
        执行完成不等于训练恢复或收益达标；GPU 变化为计划值，实际资源见详情。
      </div>
    </section>
  );
}
