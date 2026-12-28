import { useEffect, useState } from 'react';
import { loadDashboard, type Mode } from '../../api/dashboard';
import { isEffectiveEvent } from '../../domain/dashboard';
import { type Activity } from './model';

export function useActivity(mode: Mode, ids: string[], start: number, end: number) {
  const [result, setResult] = useState<Record<string, Activity | null>>({});
  const key = JSON.stringify(ids);
  useEffect(() => {
    const c = new AbortController();
    setResult({});
    const queue: string[] = JSON.parse(key);
    async function read() {
      while (queue.length && !c.signal.aborted) {
        const uid = queue.shift()!;
        try {
          const data = await loadDashboard(mode, uid, c.signal);
          const scopedEvents = data.events.filter((e) => e.occurred_at >= start && e.occurred_at < end);
          const events = scopedEvents.filter((e) => e.execution_status === 'completed');
          const effectiveRecords = events.filter(isEffectiveEvent);
          const activity = {
            failed_attempts: scopedEvents.filter(
              (e) => e.execution_status === 'failed' && e.stages.some((s) => s.name === '开始调整'),
            ).length,
            expanded: events.filter((e) => e.type === 'expand').length,
            shrunk: events.filter((e) => e.type === 'shrink').length,
            scaling_records: events,
            adjusted: events.length,
            effective: effectiveRecords.length,
            effective_records: effectiveRecords,
            complete: data.summary.complete,
          };
          if (!c.signal.aborted) setResult((old) => ({ ...old, [uid]: activity }));
        } catch {
          if (!c.signal.aborted) setResult((old) => ({ ...old, [uid]: null }));
        }
      }
    }
    void Promise.all(Array.from({ length: Math.min(3, queue.length) }, read));
    return () => c.abort();
  }, [key, start, end, mode]);
  return result;
}
