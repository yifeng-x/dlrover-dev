import { useEffect, useRef, useState } from 'react';
import { BarChart3, CalendarDays, ClipboardList, Home, PanelLeftClose, PanelLeftOpen, TrendingUp } from 'lucide-react';

export type Page = 'cluster' | 'task';
const narrowScreen = '(max-width: 950px)';
const sections = [
  { id: 'jct', label: '收益概览', icon: BarChart3 },
  { id: 'analysis', label: '训练趋势', icon: TrendingUp },
  { id: 'events', label: '事件记录', icon: CalendarDays },
];

function TaskSections() {
  // Several sections can share the same scroll position in a tall viewport.
  const clicked = useRef<{ id: string; y: number } | null>(null);
  const [active, setActive] = useState('jct');
  useEffect(() => {
    const main = document.querySelector('main')!;
    const targets = sections.map(({ id }) => document.getElementById(id)!);
    function update() {
      if (clicked.current?.y === window.scrollY) return;
      clicked.current = null;
      const atBottom = window.scrollY > 0 && window.scrollY + window.innerHeight >= document.documentElement.scrollHeight - 1;
      const current = targets.filter(el => el.getBoundingClientRect().top <= 32).pop();
      setActive(atBottom ? 'events' : current?.id ?? 'jct');
    }
    const observer = new ResizeObserver(update);
    observer.observe(main);
    window.addEventListener('scroll', update);
    window.addEventListener('resize', update);
    return () => {
      observer.disconnect();
      window.removeEventListener('scroll', update);
      window.removeEventListener('resize', update);
    };
  }, []);
  return <div className="task-sections">
    {sections.map(({ id, label, icon: Icon }) =>
      <button key={id} title={label} aria-label={label} aria-current={active === id ? 'location' : undefined}
        onClick={() => {
          document.getElementById(id)?.scrollIntoView();
          clicked.current = { id, y: window.scrollY };
          setActive(id);
        }}>
        <Icon size={17}/><span>{label}</span>
      </button>)}
  </div>;
}

export default function Sidebar({ page, ready, navigate }: {
  page: Page; ready: boolean; navigate: (page: Page) => void;
}) {
  const [compact, setCompact] = useState(() => window.matchMedia(narrowScreen).matches);
  useEffect(() => {
    const narrow = window.matchMedia(narrowScreen);
    const reset = () => setCompact(narrow.matches);
    narrow.addEventListener('change', reset);
    return () => narrow.removeEventListener('change', reset);
  }, []);
  const toggle = compact ? '展开侧边栏' : '收起侧边栏';
  return <aside className={compact ? 'sidebar compact' : 'sidebar'}>
    <a className="brand" href="#top" aria-label="DLRover">{compact ? 'DL' : 'DLRover'}</a>
    <nav aria-label="看板导航" onClick={event => {
      if ((event.target as Element).closest('button') && window.matchMedia(narrowScreen).matches) setCompact(true);
    }}>
      <button title="集群总览" aria-label="集群总览" aria-current={page === 'cluster' ? 'page' : undefined}
        onClick={() => navigate('cluster')}><Home size={19}/><span>集群总览</span></button>
      <button title="弹性任务分析" aria-label="弹性任务分析" aria-current={page === 'task' ? 'page' : undefined}
        onClick={() => navigate('task')}><ClipboardList size={19}/><span>弹性任务分析</span></button>
      {page === 'task' && ready && <TaskSections/>}
    </nav>
    <button className="sidebar-toggle" title={toggle} aria-label={toggle} aria-expanded={!compact}
      onClick={() => setCompact(!compact)}>
      {compact ? <PanelLeftOpen size={19}/> : <PanelLeftClose size={19}/>}<span>{toggle}</span>
    </button>
    <div className="sidebar-footer"><span className="live-dot" />弹性训练观测台<small>DLRover / Elastic Insights</small></div>
  </aside>;
}
