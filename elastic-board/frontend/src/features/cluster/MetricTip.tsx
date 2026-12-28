import { type ReactNode } from 'react';
import FormulaTip from '../../shared/FormulaTip';

export const gpuTip = {
  指标数据来源: (
    <>
      Prometheus <code>npu_chip_info_hbm_utilization</code> 指标。
    </>
  ),
  计算方式: (
    <>
      a. 每张芯片求平均值（按 instance + id 分组，避免多机 id 冲突）。
      <br />
      b. 对各芯片均值再求平均，得到全集群平均值。
    </>
  ),
};

export function MetricTip({ title, sections }: { title: string; sections: Record<string, ReactNode> }) {
  return (
    <FormulaTip label={'查看' + title + '说明'}>
      {Object.entries(sections).map(([label, content]) => (
        <span key={label}>
          <b>{label}</b>
          {content}
        </span>
      ))}
    </FormulaTip>
  );
}
