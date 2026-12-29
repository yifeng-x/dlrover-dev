import { errorMessage } from '../../api/http';
import { useEffect, useRef, useState } from 'react';
import { startTaskSync, loadSyncStatus } from '../../api/sync';
import type { SyncStatus } from '../../schemas/sync';

export function useTaskSync(
  enabled: boolean,
  cluster: string,
  pool: string,
  historyDay: string,
  reload: () => void,
) {
  const [status, setStatus] = useState<(SyncStatus & { error?: string }) | null>(null);
  const [attempt, setAttempt] = useState(0);
  const forced = useRef(false);
  useEffect(() => {
    if (!enabled) {
      setStatus(null);
      return;
    }
    const controller = new AbortController();
    const signal = controller.signal;
    const force = forced.current;
    forced.current = false;
    const scope = { cluster, resource_pool: pool, history_day: historyDay };
    let timer: ReturnType<typeof setTimeout>;
    let restarted = false;
    async function check(start: boolean) {
      try {
        const result = start
          ? await startTaskSync(scope, force, signal)
          : await loadSyncStatus(scope, signal);
        if (signal.aborted) return;
        if (result.state === 'idle') {
          if (!restarted) {
            restarted = true;
            void check(true);
            return;
          }
          setStatus({ state: 'failed', last_success_at: null });
          return;
        }
        setStatus(result);
        if (result.state === 'running') timer = setTimeout(() => void check(false), 750);
        else if (!result.cached) reload();
      } catch (cause) {
        if (!signal.aborted)
          setStatus((previous) => ({
            state: 'failed',
            error: errorMessage(cause, '同步未完成'),
            last_success_at: previous?.last_success_at ?? null,
          }));
      }
    }
    void check(true);
    return () => {
      controller.abort();
      clearTimeout(timer);
    };
  }, [enabled, cluster, pool, historyDay, attempt, reload]);
  return {
    status,
    refresh: () => {
      forced.current = true;
      setAttempt((n) => n + 1);
    },
  };
}
