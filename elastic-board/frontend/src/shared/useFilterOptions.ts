import { errorMessage } from '../api/http';
import { useEffect, useState } from 'react';
import { loadFilterOptions } from '../api/filters';
import type { FilterOptions } from '../schemas/filters';

export function useFilterOptions(enabled: boolean, refresh: number, tab: string) {
  const [options, setOptions] = useState<FilterOptions>([]);
  const [error, setError] = useState('');
  useEffect(() => {
    if (!enabled) {
      setOptions([]);
      setError('');
      return;
    }
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    async function read() {
      try {
        const { items } = await loadFilterOptions(controller.signal);
        if (controller.signal.aborted) return;
        setOptions(items);
        setError('');
      } catch (cause) {
        // Keep the last usable selection if a refresh fails.
        if (!controller.signal.aborted) setError(errorMessage(cause, '集群选项暂不可用'));
      } finally {
        if (!controller.signal.aborted) timer = setTimeout(read, 15000);
      }
    }
    void read();
    return () => {
      controller.abort();
      clearTimeout(timer);
    };
  }, [enabled, refresh, tab]);
  return { options: enabled ? options : [], error: enabled && !options.length ? error : '' };
}
