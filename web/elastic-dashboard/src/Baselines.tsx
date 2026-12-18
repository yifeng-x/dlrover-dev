import {useEffect, useId, useRef, useState, type ReactNode} from 'react';
import type {FilterOptions} from './useFilterOptions';
import FormulaTip from './FormulaTip';
import {Clock3, Cpu, Timer, Layers, TrendingUp, TrendingDown, Minus, X, RefreshCw, Info, type LucideIcon} from 'lucide-react';
import {DEFAULT_POOL, loadDashboard, requestJson, RequestError, type Mode} from './api';
import {demoJobs, demoDashboard} from './demo';
import {change} from './Cluster';
import './overview.css';
import {dateTime, isEffectiveEvent, jobSchema, type ElasticEvent, type Job} from './model';

type QueueSnapshot = {jobs:number|null; waitMinutes:number|null; gpus:number|null};
type ResourceSample = {total_gpus?:number; allocated_gpus?:number; running_jobs?:number; queued_jobs?:number};
type Metrics = {gpu_markers?:TrendMarker[];resource_series?:(ResourceSample|null)[];gpu_source?:string;queue_source?:string;gpu_series?:(number|null)[];gpu_coverage?:number|null;queue?:QueueSnapshot;gpu_utilization?:number|null; queue_p50_seconds?:number|null; effective_events?:number|null; total_jobs:number; measured_jobs:number; mean_seconds:number|null; p50_seconds:number|null; p95_seconds:number|null};
type Snapshot = {id:string; name:string; kind:string; resource_pool:string; strategy?:string; start:number; end:number; cutoff:number; metrics:Metrics};
const names:Record<string,string> = {disabled:'非弹性基线', enabled:'弹性基线'};
const local = (s:number)=>new Date((s+28800)*1000).toISOString().slice(0,16);
const epoch = (v:string)=>Date.parse(v+'+08:00')/1000;
const minuteValue = (v:number)=> (v/60).toLocaleString('zh-CN',{maximumFractionDigits:1});
const minutes = (v:number|null|undefined)=>v==null?'—':minuteValue(v)+' 分钟';
const endpoint='/api/v1/elastic/baselines';

async function post(path:string, body:object):Promise<Snapshot>{
  return requestJson(path?'预览基线':'保存基线', endpoint+path, {
    method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)
  }, json=>json as Snapshot);
}

function BaselineKindTip({comparison=false}:{comparison?:boolean}){
  return <FormulaTip label={comparison?'查看对比基线说明':'查看基线类型说明'}>
    {comparison && <span>先选类型，再选择同一集群中保存的基线。基线周期可以早于当前分析周期。</span>}
    <span><b>非弹性基线</b>　允许普通任务及明确关闭弹性的 ElasticJob；周期内有调整执行记录或开关待确认时无法创建。</span>
    <span><b>弹性基线</b>　周期内至少有一个任务明确开启弹性。开启后未触发调整的任务也计入该策略周期。</span>
  </FormulaTip>;
}

function CreateBaseline({demo,cluster,pool,start,end,initialKind,onClose,onSave}:{initialKind:string;demo:boolean;cluster:string;pool:string;start:number;end:number;onClose:()=>void;onSave:(s:Snapshot, cluster:string)=>void}){
  const dialog=useRef<HTMLDialogElement>(null);
  useEffect(()=>{
    const node=dialog.current!;
    node.showModal();
    return ()=>node.close();
  },[]);
  const [name,setName]=useState(''),[kind,setKind]=useState(initialKind),[strategy,setStrategy]=useState('');
  const example=demo ? exampleBaselines(pool).find(b=>b.kind===kind) : undefined;
  const [from,setFrom]=useState(example?local(example.start):Number.isFinite(start)?local(start):'');
  const [to,setTo]=useState(example?local(example.end):Number.isFinite(end)?local(end):'');
  const [confirmed,setConfirmed]=useState(false);
  const [preview,setPreview]=useState<Snapshot|null>(null),[error,setError]=useState(''),[busy,setBusy]=useState(false);

  const examplePeriod=example && example.start===epoch(from) && example.end===epoch(to);
  function changeKind(value:string){
    if(examplePeriod){
      const next=exampleBaselines(pool).find(b=>b.kind===value);
      if(next){setFrom(local(next.start));setTo(local(next.end));}
    }
    setKind(value);setConfirmed(false);
  }

  async function submit(save:boolean){
    setBusy(true);setError('');
    try{
      const form={cluster,resource_pool:pool,name:name.trim(),kind,strategy:strategy.trim(),confirmed,start:epoch(from),end:epoch(to)};
      if(!(form.start<form.end)){setError('周期结束时间须晚于开始时间');return;}
      if(!form.name){setError('请输入基线名称');return;}
      if(kind==='enabled'&&!form.strategy){setError('请输入策略版本');return;}
      if(save&&!preview) return;
      let result:Snapshot;
      if(demo){
        result=save?preview!:demoPreview(form);
      }else{
        result=await post(save?'':'/preview',{...form,preview_id:save?preview?.id:undefined,preview_cutoff:save?preview?.cutoff:undefined});
      }
      if(save) onSave(result,cluster); else setPreview(result);
    }catch(e){
      const hint=e instanceof RequestError?e.formHint:undefined;
      setError(hint || (demo && e instanceof Error && !(e instanceof DOMException)?e.message:save?'基线未保存，请重试':'预览暂不可用，请重试'));
      if(!save||hint) setPreview(null);
    }finally{setBusy(false);}
  }
  return <dialog ref={dialog} className="baseline-drawer create-baseline" aria-labelledby="baseline-heading" onCancel={e=>{e.preventDefault();if(!busy)onClose();}}>
    <div className="baseline-drawer-heading">
      <h2 id="baseline-heading">创建对比基线 {demo&&<span className="badge blue">示例数据</span>}</h2>
      <button type="button" className="drawer-close" disabled={busy} onClick={onClose} aria-label="关闭创建基线抽屉">
        <X size={18} strokeWidth={1.7} aria-hidden="true"/>
      </button>
    </div>
    <p>{cluster}{demo?' · 演示基线仅保存在当前浏览器':''}</p>
    <form onChange={()=>{setPreview(null);setError('');}} onSubmit={e=>{e.preventDefault();void submit(false);}}>
    <fieldset disabled={busy}><legend>基线设置</legend>
    <label>基线名称<input required maxLength={512} value={name} onChange={e=>setName(e.target.value)} placeholder="例如 A100 关闭弹性对照测试"/></label>
    <div className="drawer-kind"><div className="kind-caption"><label htmlFor="drawer-kind">基线类型</label><BaselineKindTip/></div><select id="drawer-kind" value={kind} onChange={e=>changeKind(e.target.value)}>{Object.entries(names).map(([k,v])=><option key={k} value={k}>{v}</option>)}</select></div>
    {kind==='enabled'&&<label>策略版本<input required value={strategy} onChange={e=>setStrategy(e.target.value)}/></label>}
    <label>周期开始（北京时间）<input required type="datetime-local" value={from} onChange={e=>setFrom(e.target.value)}/></label>
    <label>周期结束（不含）<input required type="datetime-local" value={to} onChange={e=>setTo(e.target.value)}/></label>
    <label><input type="checkbox" required checked={confirmed} onChange={e=>setConfirmed(e.target.checked)}/>人工确认该周期内全池{kind==='disabled'?'关闭弹性':'使用所填弹性策略'}</label>
    </fieldset>
    <section className="snapshot-preview" aria-labelledby="snapshot-heading">
      <div className="snapshot-heading">
        <h3 id="snapshot-heading">指标快照预览</h3>
        {preview&&<small title="北京时间">统计截止 {local(preview.cutoff).slice(5).replace('T',' ')}</small>}
        <button type="submit" disabled={busy}><RefreshCw size={14}/>{preview?'重新计算':'计算预览'}</button>
      </div>
      {preview&&<>
        <div className="snapshot-grid">{[
          ['平均 JCT',preview.metrics.mean_seconds==null?null:minuteValue(preview.metrics.mean_seconds),'分钟'],
          [preview.metrics.gpu_source==='mock'?'GPU 平均使用率（模拟）':'GPU 平均使用率',preview.metrics.gpu_utilization,'%'],
          ['排队时长 P50',preview.metrics.queue_p50_seconds==null?null:minuteValue(preview.metrics.queue_p50_seconds),'分钟'],
          ['有效弹性总次数',preview.metrics.effective_events,'次'],
        ].map(([label,value,unit])=><div key={label}><span>{label}</span><strong>{value??'—'} {value!=null&&<em>{unit}</em>}</strong></div>)}</div>
        <dl className="snapshot-summary">
          <div><dt>有效完成任务</dt><dd>{preview.metrics.measured_jobs} / {preview.metrics.total_jobs}</dd></div>
          <div><dt>GPU 监控覆盖率</dt><dd>{preview.metrics.gpu_coverage==null?'—':preview.metrics.gpu_coverage+'%'}</dd></div>
          <div><dt>JCT P50 / P95</dt><dd>{preview.metrics.p50_seconds==null?'—':minuteValue(preview.metrics.p50_seconds)} / {minutes(preview.metrics.p95_seconds)}</dd></div>
        </dl>
        <div className="snapshot-note"><Info size={15}/>保存后固定本次指标与样本量，可在同一集群复用。</div>
      </>}
    </section></form>
    {error&&<p role="alert" className="error">{error}</p>}
    <footer><button disabled={busy} onClick={onClose}>取消</button><button className="primary" disabled={!preview||busy} onClick={()=>submit(true)}>保存并设为当前对比基线</button></footer>
  </dialog>;
}

const demoEnd = demoJobs[0].completed_at! + 20*60;
const day = 86400;
// Observed queue snapshots at the ends of the four demo periods.
const demoQueues:QueueSnapshot[]=[
  {jobs:9, waitMinutes:72, gpus:20},
  {jobs:15, waitMinutes:180, gpus:32},
  {jobs:11, waitMinutes:110, gpus:24},
  {jobs:13, waitMinutes:143, gpus:28},
];
function demoQueueAt(end:number){
  const daysAgo=(demoEnd-end)/day;
  return Number.isInteger(daysAgo)?demoQueues[daysAgo]:undefined;
}
function exampleBaselines(pool:string):Snapshot[]{
  return Object.entries(names).map(([kind,name],i)=>({
    id:'demo-'+kind,name,kind,resource_pool:pool,start:demoEnd-(i+2)*day,end:demoEnd-(i+1)*day,cutoff:demoEnd,
    metrics:{queue:demoQueueAt(demoEnd-(i+1)*day),total_jobs:20,measured_jobs:18,mean_seconds:[7200,6000][i],p50_seconds:5700,p95_seconds:9000,
      gpu_utilization:[56,68][i],gpu_coverage:[98,99][i],queue_p50_seconds:[720,600][i],effective_events:[0,6][i]}
  }));
}

type DemoForm = Pick<Snapshot,'name'|'kind'|'resource_pool'|'start'|'end'> & {cluster:string; strategy:string; confirmed:boolean};

function demoPreview(form:DemoForm):Snapshot{
  const {name,kind,start,end,resource_pool,strategy,cluster}=form;
  if(!(start>=0 && start<end && end<=demoEnd)) throw new Error('请选择演示统计截止时间前已结束的周期');
  if(!form.confirmed) throw new Error('请确认该周期的弹性配置');
  const scoped=demoJobs.filter(j=>j.cluster===cluster);
  const jobs=scoped.filter(j=>j.submitted_at>=start && j.submitted_at<end);
  const preset=exampleBaselines(resource_pool).find(b=>b.start===start && b.end===end);
  if(!jobs.length && !preset) throw new Error('该周期没有演示样本，请选择当前演示周期或已有基线的完整周期');
  const adjustments=scoped.flatMap(j=>demoDashboard(j.uid).events).filter(e=>e.execution_status==='completed' && e.occurred_at>=start && e.occurred_at<end);
  const activeJobs=scoped.filter(j=>j.submitted_at<end && (j.completed_at==null || j.completed_at>=start));
  const enabledJob=activeJobs.find(j=>j.elasticity_enabled);
  if(kind==='disabled' && enabledJob) throw new Error(`任务「${enabledJob.name}」已开启弹性，请核对基线类型和周期`);
  if(kind==='enabled' && !enabledJob && preset?.kind!=='enabled') throw new Error('该周期未发现明确开启弹性的任务，请核对基线类型和周期');
  if(kind==='disabled' && (adjustments.length || (preset && preset.kind!=='disabled'))) throw new Error('该演示周期无法确认为全池关闭弹性，请选择全池关闭弹性的样本周期');
  const times=jobs.flatMap(j=>j.actual_seconds==null?[]:[j.actual_seconds]).sort((a,b)=>a-b);
  const metrics=preset?.metrics??{
    queue:demoQueueAt(end),total_jobs:jobs.length,measured_jobs:times.length,
    mean_seconds:times.length?times.reduce((a,b)=>a+b,0)/times.length:null,
    p50_seconds:times[Math.ceil(times.length*.5)-1]??null,p95_seconds:times[Math.ceil(times.length*.95)-1]??null,
    gpu_utilization:72,gpu_coverage:98,queue_p50_seconds:480,
    effective_events:jobs.every(j=>demoDashboard(j.uid).summary.complete)?adjustments.filter(isEffectiveEvent).length:null
  };
  return {id:'manual-demo-'+Array.from(crypto.getRandomValues(new Uint32Array(4))).join('-'),name,kind,strategy,resource_pool,start,end,cutoff:demoEnd,metrics};
}

type EventRecord = Pick<ElasticEvent,'id'|'occurred_at'|'type'>;
type TrendMarker = {at:number; kind:'expand'|'shrink'; job:string};
const markerStyles = {
  expand:{label:'弹性扩容',color:'#358744',stroke:'#358744',background:'#e8f4ea'},
  shrink:{label:'弹性缩容',color:'#99550f',stroke:'#efb867',background:'#fff0e0'},
};
type Activity = {name?:string;scaling_records?:EventRecord[];effective_records?:Pick<ElasticEvent,'id'|'occurred_at'|'type'>[];failed_attempts?:number;expanded:number; shrunk:number; adjusted:number; effective:number; complete:boolean};
function useActivity(mode:Mode, ids:string[],start:number,end:number){
  const [result,setResult]=useState<Record<string,Activity|null>>({});
  const key=JSON.stringify(ids);
  useEffect(()=>{
    const c=new AbortController();
    setResult({});
    const queue:string[]=JSON.parse(key);
    async function read(){
      while(queue.length && !c.signal.aborted){
        const uid=queue.shift()!;
        try {
          const data=await loadDashboard(mode,uid,c.signal);
          const scopedEvents=data.events.filter(e=>e.occurred_at>=start && e.occurred_at<end);
          const events=scopedEvents.filter(e=>e.execution_status==='completed');
          const effectiveRecords=events.filter(isEffectiveEvent);
          const activity={failed_attempts:scopedEvents.filter(e=>e.execution_status==='failed' && e.stages.some(s=>s.name==='开始调整')).length,expanded:events.filter(e=>e.type==='expand').length,shrunk:events.filter(e=>e.type==='shrink').length,
            scaling_records:events,adjusted:events.length,effective:effectiveRecords.length,effective_records:effectiveRecords,complete:data.summary.complete};
          if(!c.signal.aborted)setResult(old=>({...old,[uid]:activity}));
        } catch {
          if(!c.signal.aborted)setResult(old=>({...old,[uid]:null}));
        }
      }
    }
    void Promise.all(Array.from({length:Math.min(3,queue.length)},read));
    return ()=>c.abort();
  },[key,start,end,mode]);
  return result;
}

const gpuTip = {
  指标数据来源: <>Prometheus <code>npu_chip_info_hbm_utilization</code> 指标。</>,
  计算方式: <>a. 每张芯片求平均值（按 instance + id 分组，避免多机 id 冲突）。<br/>b. 对各芯片均值再求平均，得到全集群平均值。</>,
};

function MetricTip({title, sections}: {title:string; sections:Record<string, ReactNode>}) {
  return <FormulaTip label={'查看'+title+'说明'}>
    {Object.entries(sections).map(([label, content])=>
      <span key={label}><b>{label}</b>{content}</span>)}
  </FormulaTip>;
}

const gpuAxisLevels = [1, 2, 5, 10, 15, 20, 25, 30, 40, 50, 60, 70, 80, 90, 100];

export function gpuAxisTicks(autoScale: boolean, ...visibleSeries: {value:number|null}[][]) {
  if (!autoScale) return [0, 25, 50, 75, 100];
  let peak = 0;
  for (const samples of visibleSeries) {
    for (const {value} of samples) {
      if (value !== null && Number.isFinite(value)) peak = Math.max(peak, value);
    }
  }
  const upper = gpuAxisLevels.find(level => level >= peak * 1.15) ?? 100;
  return Array.from({length: 6}, (_, i) => i * upper / 5);
}

type GpuPeriod = {
  label:string;
  start:number;
  end:number;
  metrics?:Pick<Metrics,'gpu_utilization'|'gpu_series'|'resource_series'|'gpu_source'>;
  markers?:TrendMarker[];
};

function period(a:number,b:number){
  const offset=local(a).slice(0,4)===local(b).slice(0,4)?5:0;
  return local(a).slice(offset).replace('T',' ')+' – '+local(b).slice(offset).replace('T',' ');
}

export function overlapNotice(current:Pick<GpuPeriod,'start'|'end'>, baseline:Pick<GpuPeriod,'start'|'end'>){
  const overlap=Math.min(current.end,baseline.end)-Math.max(current.start,baseline.start);
  if(!(overlap>0)) return null;
  const percentage=100*overlap/(current.end-current.start);
  return '当前周期有 '+(percentage<0.01?'不足 0.01':percentage.toFixed(2))+'% 的时间与基线周期重叠，收益对比仅供参考。';
}

function gpuSamples({metrics}:GpuPeriod,demo:boolean){
  const mean=metrics?.gpu_utilization;
  const series=demo ? Array.from({length:25},(_,i)=>mean==null?null:mean+4*Math.sin(i*Math.PI/6))
    : metrics?.gpu_series??[];
  // Each real sample represents the left edge of a bucket in [start, end).
  return series.map((value,i)=>{
    const fraction=i/(demo?24:series.length);
    return {fraction,value,x:50+600*fraction};
  });
}

export function GpuTrend({current,baseline,demo=false}:{current:GpuPeriod;baseline?:GpuPeriod;demo?:boolean}){
  const [showBaseline,setBaseline]=useState(true);
  const [showEvents,setEvents]=useState(true);
  const [autoScale,setAutoScale]=useState(true);
  const [showArea,setArea]=useState(true);
  const [unified,setUnified]=useState(true);
  const periods=showBaseline&&baseline?[current,baseline]:[current];
  const samples=periods.map(item=>gpuSamples(item,demo));
  const sharedTicks=unified?gpuAxisTicks(autoScale,...samples):null;
  return <section className="panel gpu-trend">
    <h2 className="gpu-trend-title">GPU 平均使用率趋势<MetricTip title="GPU 平均使用率趋势" sections={gpuTip}/></h2>
    <div className="gpu-controls">
      {baseline&&<label><input type="checkbox" checked={showBaseline} onChange={e=>setBaseline(e.target.checked)}/>展示基线</label>}
      <label><input type="checkbox" checked={showEvents} onChange={e=>setEvents(e.target.checked)}/>弹性事件</label>
      <label><input type="checkbox" checked={showArea} onChange={e=>setArea(e.target.checked)}/>面积填充</label>
      <div className="gpu-axis">
        <label><input type="checkbox" checked={autoScale} onChange={e=>setAutoScale(e.target.checked)}/>纵轴自适应</label>
        <FormulaTip label="查看纵轴自适应说明">
          勾选后，纵轴从 0% 开始，上限根据可见曲线的最大值自动调整。默认统一两张图的纵轴范围。取消勾选后，纵轴固定为 0～100%。
        </FormulaTip>
      </div>
      {periods.length>1&&<label><input type="checkbox" disabled={!autoScale} checked={unified||!autoScale}
        onChange={e=>setUnified(e.target.checked)}/>统一纵轴</label>}
    </div>
    {periods.map((item,i)=><GpuPlot key={i} item={item} isBaseline={i===1} demo={demo}
      points={samples[i]} yTicks={sharedTicks??gpuAxisTicks(autoScale,samples[i])}
      showEvents={showEvents} showArea={showArea}/>)}
  </section>;
}

function GpuPlot({item,isBaseline,demo,points,yTicks,showEvents,showArea}:{
  item:GpuPeriod;isBaseline:boolean;demo:boolean;points:ReturnType<typeof gpuSamples>;
  yTicks:number[];showEvents:boolean;showArea:boolean;
}){
  const {start,end,label,metrics,markers}=item;
  const duration=end-start;
  const color=isBaseline?'var(--gpu-baseline)':'#176afa';
  const mockLabel=demo?'示意':metrics?.gpu_source==='mock'?'模拟数据':'';
  const gradient=useId();
  const panelRef=useRef<HTMLDivElement>(null);
  const [chartWidth,setChartWidth]=useState(675);
  useEffect(()=>{
    const panel=panelRef.current;
    if (!panel) return;
    const observer=new ResizeObserver(([entry])=>setChartWidth(entry.contentRect.width));
    observer.observe(panel);
    return ()=>observer.disconnect();
  },[]);
  const [hover,setHover]=useState<{index:number;x:number;y:number}|null>(null);
  const yMax=yTicks[yTicks.length-1];
  const y=(value:number)=>132-112*value/yMax;
  const curve=points.map((p,i)=>p.value===null?'':(points[i-1]?.value==null?'M':'L')+
    p.x+','+y(p.value)).join(' ');
  const area:string[]=[];
  let segment:string[]=[];
  let firstX=0,lastX=0;
  function closeSegment(){
    if(segment.length) area.push(segment.join(' '),`L${lastX},132 L${firstX},132 Z`);
    segment=[];
  }
  for(const sample of points){
    if(sample.value===null){closeSegment();continue;}
    lastX=sample.x;
    if(!segment.length) firstX=lastX;
    segment.push(`${segment.length?'L':'M'}${lastX},${y(sample.value)}`);
  }
  closeSegment();
  const labels=[-Infinity,-Infinity];
  const annotations=(showEvents?markers??[]:[]).filter(m=>m.at>=start&&m.at<end)
    .sort((a,b)=>a.at-b.at).map(marker=>{
      const fraction=(marker.at-start)/duration;
      const x=50+fraction*600;
      const labelX=Math.max(52,Math.min(642,x));
      const lane=labels.findIndex(right=>right+58<=labelX);
      if(lane>=0) labels[lane]=labelX;
      const index=Math.floor(fraction*(demo?24:points.length));
      const sample=points[index];
      const next=points[index+1];
      let value=sample?.value??null;
      if(value!==null && sample.fraction<fraction){
        value=next?.value!=null ? value+(next.value-value)*(fraction-sample.fraction)/(next.fraction-sample.fraction) : null;
      }
      return {marker,x,labelX,lane,value};
    });
  const active=hover?points[hover.index]:null;
  const days = duration / day;
  const divisions = days >= 2 ? Math.min(7, Math.floor(days)) : 4;
  const showYear=days>=2 && local(start).slice(0,4)!==local(end).slice(0,4);
  const plotWidth=Math.min(chartWidth,675)*600/675;
  const labelWidth=showYear ? 112 : duration<240 ? 94 : 78;
  const angled=plotWidth/divisions<labelWidth+16;
  const spacing=angled ? labelWidth*0.87+12 : labelWidth+16;
  const tickIntervals=Math.max(1,Math.min(divisions,Math.floor(plotWidth/spacing)));
  const labelY=angled ? 147+labelWidth*0.25 : 151;
  const resources=demo ? {total_gpus:64,allocated_gpus:48,running_jobs:6,queued_jobs:2}
    : hover?metrics?.resource_series?.[hover.index]:undefined;
  const resourceRows=[
    ['集群 GPU 总数',resources?.total_gpus,'卡'],
    ['已分配 GPU 数量',resources?.allocated_gpus,'卡'],
    ['运行中任务',resources?.running_jobs,'个'],
    ['排队中任务',resources?.queued_jobs,'个'],
  ] as const;
  const tipWidth=Math.min(262,chartWidth);
  const tipLeft=hover&&hover.x+12+tipWidth<=chartWidth?hover.x+12:Math.max(0,(hover?.x??0)-tipWidth-12);
  const percent=(value:number|null)=>value===null?'—':value.toFixed(2)+'%';
  return <div ref={panelRef} className="gpu-period">
    <div className="gpu-period-heading">
      <strong style={{color}}>● {label}</strong>
      <span>{period(start,end)}</span>
      {mockLabel&&<small className="badge blue">{mockLabel}</small>}
      <b>平均 {percent(metrics?.gpu_utilization??null)}</b>
    </div>
    {showEvents&&!markers&&<small className="muted">此基线快照未保存弹性事件明细</small>}
    {!points.some(p=>p.value!==null)?<p className="trend-empty">{label}暂无 GPU 平均使用率采样</p>:
    <div className="gpu-plot"><svg viewBox={`0 -30 675 ${30+(angled ? Math.ceil(labelY+labelWidth*0.25+12) : 162)}`} role="img" aria-label={`${label} GPU 平均使用率，纵轴 0～${yMax}%`}>
      {yTicks.map(n=><g key={n}><text x="42" y={y(n)+4} textAnchor="end">{n}%</text><path d={`M50 ${y(n)}h600`} stroke="#dce2e8" strokeDasharray="1 4" strokeLinecap="round" vectorEffect="non-scaling-stroke"/></g>)}
      {showArea&&<><defs><linearGradient id={gradient} x2="0" y2="1"><stop stopColor={color} stopOpacity=".22"/><stop offset="1" stopColor={color} stopOpacity=".02"/></linearGradient></defs>
        <path d={area.join(' ')} fill={`url(#${gradient})`}/></>}
      <path d={curve} stroke={color} fill="none" strokeWidth="2" vectorEffect="non-scaling-stroke" strokeLinejoin="round"/>
      {points.map((p,i)=>p.value!==null && points[i-1]?.value==null && points[i+1]?.value==null &&
        <circle key={i} cx={p.x} cy={y(p.value)} r="2.7" fill="white" strokeWidth="1.5" stroke={color}/>)}
      {Array.from({length:tickIntervals+1}, (_,i)=>{
        const fraction=i/tickIntervals;
        const at=start+duration*fraction;
        const stamp=local(at);
        const date=stamp.slice(showYear?0:5,10);
        const time=duration<240 ? dateTime(at).split(' ').pop() : stamp.slice(11);
        const tickX=50+600*fraction;
        const labelX=Math.max(labelWidth/2,Math.min(675-labelWidth/2,tickX));
        return <g key={i}>
          <line x1={tickX} x2={tickX} y1="132" y2="138" stroke="#8796aa" vectorEffect="non-scaling-stroke"/>
          <text x={labelX} y={labelY} textAnchor="middle"
            transform={angled ? `rotate(-30 ${labelX} ${labelY})` : undefined}>
            {date+' '+time}
          </text>
        </g>;
      })}
      <rect x="50" y="20" width="600" height="112" fill="transparent" style={{cursor:'crosshair'}}
        onPointerMove={event=>{
          const bounds=event.currentTarget.getBoundingClientRect();
          const fraction=Math.max(0,Math.min(1,(event.clientX-bounds.left)/bounds.width));
          setHover({index:points.reduce((nearest,p,i)=>Math.abs(p.fraction-fraction)<Math.abs(points[nearest].fraction-fraction)?i:nearest,0),x:event.clientX-event.currentTarget.ownerSVGElement!.getBoundingClientRect().left,
            y:event.clientY-event.currentTarget.ownerSVGElement!.getBoundingClientRect().top});
        }} onPointerLeave={()=>setHover(null)} onPointerCancel={()=>setHover(null)}/>
      {annotations.map(({marker,x,labelX,lane,value},i)=>{
        const {color,stroke,background,label}=markerStyles[marker.kind];
        const top=lane===0?-25:-4;
        return <g key={i} onPointerEnter={()=>setHover(null)}>
          <title>{dateTime(marker.at)+' · '+marker.job+' · '+label}</title>
          <line x1={x} x2={x} y1={lane<0?20:top+18} y2="132" stroke={stroke} strokeDasharray="4 4"/>
          {value!==null&&<circle cx={x} cy={y(value)} r="3.6" fill={color} stroke="white"/>}
          {lane>=0&&<g transform={`translate(${labelX} ${top})`}>
            <rect x="-26" width="52" height="18" rx="4" fill={background}/>
            <text textAnchor="middle" y="13" fill={color}>{label}</text>
          </g>}
        </g>;
      })}
      {active&&hover&&<g pointerEvents="none">
        <line x1={active.x} x2={active.x} y1="20" y2="132" stroke="#263442" strokeWidth="1.5" vectorEffect="non-scaling-stroke"/>
        {active.value!==null&&<circle cx={active.x} cy={y(active.value)} r="3.5" fill={color} stroke="white"/>}
      </g>}
    </svg>
    {active&&hover&&<div className="gpu-tooltip" role="tooltip" style={{width:tipWidth,left:tipLeft,top:Math.max(0,hover.y-60)}}>
      <div className="gpu-tooltip-heading"><strong>{dateTime(start+duration*active.fraction)}</strong>
        {mockLabel&&<small>{mockLabel}</small>}</div>
      <dl>
        <dt className={isBaseline?'gpu-baseline-label':'gpu-current-label'}>{label} GPU 使用率</dt>
        <dd><strong>{percent(active.value)}</strong></dd>
      </dl>
      <dl>{resourceRows.map(([label,count,unit])=><div className="gpu-resource-row" key={label}>
        <dt>{label}</dt><dd>{count==null?'暂无数据':count+' '+unit}</dd>
      </div>)}</dl>
    </div>}
    </div>}
  </div>;
}

function comparisonTone(delta:number|null, lower?:boolean){
  if(delta===null || delta===0 || lower===undefined) return 'steady';
  return (delta<0)===lower?'better':'worse';
}

function OverviewMetric({title,tip,icon:Icon,before,current,delta=null,deltaUnit="%",lower,children}:{
  title:string; tip:Record<string, ReactNode>; icon:LucideIcon; before?:string; current:string; deltaUnit?:string;
  delta?:number|null; lower?:boolean; children?:ReactNode;
}){
  const Trend=delta===null||delta===0?Minus:delta>0?TrendingUp:TrendingDown;
  const tone=comparisonTone(delta,lower);
  return <section className="panel overview-metric">
    <h2>{title}<MetricTip title={title} sections={tip}/>
      <span className="overview-metric-icon"><Icon size={18} aria-hidden="true"/></span>
    </h2>
    <div className="overview-metric-body">
      <div><strong>{current}</strong>{before!==undefined&&<p>基线 {before}</p>}</div>
      {delta!==null&&<div className={'overview-change '+tone}>
        <span><Trend size={16} aria-hidden="true"/>{delta===0?'与基线持平':delta<0?'较基线下降':'较基线上升'}</span>
        <b>{Number(Math.abs(delta).toFixed(1))}{deltaUnit==='%'?'%':<small>{deltaUnit.trim()}</small>}</b>
      </div>}
    </div>
    {children}
  </section>;
}

type Props={mode:Mode;options:FilterOptions;jobs:Job[];loadingJobs:boolean;jobsFailed:boolean;onRefresh:()=>void;onJob:(job:Job)=>void};
export default function Baselines({mode,options,jobs,loadingJobs,jobsFailed,onRefresh,onJob}:Props){
  const demo=mode==='demo';
  const [clusterChoice,setCluster]=useState('');
  const clusters=demo?[...new Set(jobs.map(j=>j.cluster).filter(Boolean))]:options.map(o=>o.cluster);
  const cluster=clusters.includes(clusterChoice)?clusterChoice:clusters[0]??'';
  const pool=DEFAULT_POOL;
  const [now,setNow]=useState(()=>demo?demoEnd:Math.floor(Date.now()/1000));
  const [range,setRange]=useState('24'),[from,setFrom]=useState(local(now-day)),[to,setTo]=useState(local(now));
  const [items,setItems]=useState<Snapshot[]>([]),[selected,setSelected]=useState(''),[open,setOpen]=useState(false);
  const [error,setError]=useState(''),[detail,setDetail]=useState(true),[filter,setFilter]=useState('all');
  const key=mode+':baseline:'+JSON.stringify([cluster,pool]);
  const [kindChoice,setKindChoice]=useState<{scope:string;kind:string}|null>(null);
  const kind=kindChoice?.scope===key ? kindChoice.kind : localStorage.getItem(key+':kind')==='enabled'?'enabled':'disabled';
  function chooseKind(value:string,scope=key){
    localStorage.setItem(scope+':kind',value);
    setKindChoice({scope,kind:value});
  }
  const [refreshList,setRefreshList]=useState(0);
  const [loadingList,setLoadingList]=useState(false);
  const selectionKey=key+':'+kind;
  useEffect(()=>{
    const c=new AbortController();
    setItems([]);setSelected('');setError('');setLoadingList(!!cluster);
    function apply(rows:Snapshot[]){
      if(c.signal.aborted)return;
      const sorted=rows.filter(b=>b.kind===kind && b.resource_pool===pool)
        .sort((a,b)=>b.end-a.end || b.cutoff-a.cutoff || a.id.localeCompare(b.id));
      setItems(sorted);
      const saved=localStorage.getItem(selectionKey)??localStorage.getItem(key)??(!demo?localStorage.getItem(key.slice(4)):null);
      setSelected(sorted.find(b=>b.id===saved)?.id??sorted[0]?.id??'');
      setLoadingList(false);
    }
    function failed(){
      if(!c.signal.aborted){setError('基线列表暂不可用');setLoadingList(false);}
    }
    if(cluster && demo){
      try {
        const prefix=mode+':baseline:';
        const saved=Object.keys(localStorage).filter(k=>k.startsWith(prefix)&&k.endsWith(':items'))
          .filter(k=>JSON.parse(k.slice(prefix.length,-6))[0]===cluster)
          .flatMap(k=>JSON.parse(localStorage.getItem(k)??'[]') as Snapshot[]);
        apply([...saved,...exampleBaselines(pool)]);
      }
      catch { failed(); }
    }
    if(cluster && !demo){
      const query=new URLSearchParams({cluster,resource_pool:pool,kind});
      requestJson('基线列表',endpoint+'?'+query,{signal:c.signal},json=>json.items as Snapshot[])
        .then(apply).catch(failed);
    }
    return ()=>c.abort();
  },[cluster,pool,key,selectionKey,kind,now,demo,refreshList]);
  const start=range==='custom'?epoch(from):now-Number(range)*3600,end=range==='custom'?epoch(to):now;
  const valid=Number.isFinite(start)&&Number.isFinite(end)&&start<end;
  const scoped=jobs.filter(j=>j.cluster===cluster);
  const demoRows=scoped.filter(j=>j.submitted_at!=null&&j.submitted_at>=start&&j.submitted_at<end);
  const samples=demoRows.flatMap(j=>j.status==='completed'&&j.actual_seconds!=null?[j.actual_seconds]:[]);
  const localMean=samples.length?samples.reduce((a,b)=>a+b,0)/samples.length:null;
  const baseline=items.find(b=>b.id===selected),base=baseline?.metrics;
  const demoActivity=useActivity(mode,demo?demoRows.map(j=>j.uid):[],start,end);
  const scope=new URLSearchParams({cluster,resource_pool:pool,start:String(start),end:String(end)}).toString();
  type OverviewData={jobs:Job[];metrics:Metrics;activity:Record<string,Activity|null>};
  const [response,setResponse]=useState<{scope:string;data:OverviewData}|null>(null);
  const [phase,setPhase]=useState<'loading'|'ready'|'error'>('loading');
  useEffect(()=>{
    const controller=new AbortController();
    setResponse(null);setPhase('loading');
    if(!demo && cluster && valid){
      requestJson('集群总览','/api/v1/elastic/overview?'+scope,{signal:controller.signal},
        body=>({...body,jobs:jobSchema.array().parse(body.jobs)}) as OverviewData).then(data=>{
          if(!controller.signal.aborted){setResponse({scope,data});setPhase('ready');}
        }).catch(()=>{if(!controller.signal.aborted)setPhase('error');});
    }
    return ()=>controller.abort();
  },[demo,cluster,scope,valid,now]);
  const remote=response?.scope===scope?response.data:null;
  const rows=demo?demoRows:remote?.jobs??[];
  const mean=demo?localMean:remote?.metrics.mean_seconds??null;
  const activity=demo?demoActivity:remote?.activity??{};
  const markers:TrendMarker[]=[];
  function addScaling(job:string,events:EventRecord[]){
    for(const e of events){
      if(e.type==='expand'||e.type==='shrink') markers.push({at:e.occurred_at,kind:e.type,job});
    }
  }
  if(demo){
    for(const j of scoped) addScaling(j.name,demoDashboard(j.uid).events.filter(e=>e.execution_status==='completed'));
  }else{
    for(const [uid,a] of Object.entries(activity)) addScaling(a?.name??uid,a?.scaling_records??a?.effective_records??[]);
  }
  const activityLoading=(demo||!!remote)&&rows.some(j=>!(j.uid in activity));
  const effective=rows.reduce((n,j)=>n+(activity[j.uid]?.effective??0),0);
  const partial=rows.some(j=>!activity[j.uid]?.complete);
  const showDemo=demo&&rows.length>0;
  const gpu=showDemo?72:remote?.metrics.gpu_utilization??null, queue=showDemo?480:remote?.metrics.queue_p50_seconds??null;
  const overlap=baseline&&overlapNotice({start,end},baseline);
  const currentQueue=demo&&cluster&&valid?demoQueueAt(end):remote?.metrics.queue;
  const delta=change(base?.mean_seconds??null,mean);
  function choose(id:string){setSelected(id);localStorage.setItem(selectionKey,id);}
  const visible=rows.filter(j=>filter==='all'||(filter==='adjusted'?(activity[j.uid]?.adjusted||activity[j.uid]?.failed_attempts):activity[j.uid]?.effective));
  return <div className="overview">
    <section className="cluster-filters"><label>集群<select value={cluster} disabled={!clusters.length} onChange={e=>{setCluster(e.target.value);}}>{!clusters.length&&<option value="">未配置集群</option>}{clusters.map(c=><option key={c}>{c}</option>)}</select></label>
    <div className="range-field" role="group" aria-label="时间范围"><span>时间范围</span><div className="tabs">{[['24','最近24小时'],['168','最近7天'],['custom','自定义范围']].map(([k,v])=><button key={k} className={range===k?'selected':''} aria-pressed={range===k} onClick={()=>setRange(k)}>{v}</button>)}</div></div>
    {range==='custom'&&<div className="range-dates"><label>从<input aria-label="开始时间" type="datetime-local" value={from} onChange={e=>setFrom(e.target.value)}/></label><label>至<input aria-label="结束时间" type="datetime-local" value={to} onChange={e=>setTo(e.target.value)}/></label></div>}
    <button className="primary" disabled={!valid||!cluster} onClick={()=>{setNow(demo?demoEnd:Math.floor(Date.now()/1000));onRefresh();}}>查询</button></section>
    {!valid&&<p role="alert">结束时间须晚于开始时间</p>}
    <section className="comparison-strip">
    <div className="kind-caption"><label htmlFor="comparison-kind">对比基线类型</label><BaselineKindTip comparison/></div>
    <select id="comparison-kind" value={kind} onChange={e=>chooseKind(e.target.value)}>{Object.entries(names).map(([k,v])=><option key={k} value={k}>{v}</option>)}</select>
    {items.length>0 ? <label>可选基线<select value={selected} onChange={e=>choose(e.target.value)}>
      {items.map(b=><option key={b.id} value={b.id}>{b.name} · {period(b.start,b.end)}</option>)}
    </select></label> : <span role="status">{loadingList?'正在加载基线…':error||(!cluster?'请先在 ConfigMap 中配置集群':'当前集群暂无此类型的基线，请创建基线。')}</span>}
    {error&&<button type="button" onClick={()=>setRefreshList(n=>n+1)}>重试</button>}
    {baseline&&<span>基线周期 {period(baseline.start,baseline.end)}</span>}{valid&&<span>当前周期 {period(start,end)}</span>}
    <button className="primary" aria-haspopup="dialog" disabled={!cluster} onClick={()=>setOpen(true)}>创建基线</button></section>
    {overlap&&<div className="gpu-overlap" role="status"><Info size={16}/>{overlap}</div>}
    <div className="overview-cards">
      <OverviewMetric title="平均 JCT" icon={Clock3} tip={{
        指标含义:'所选周期内完成且有有效时间记录的任务，从提交到完成的平均时长。',
        计算公式:'平均 JCT = 各有效样本的（完成时间 − 提交时间）之和 ÷ 有效样本数。较基线变化率 =（当前值 − 基线值）÷ 基线值 × 100%。',
        作用:'判断任务平均完成得是否更快。比较时可结合卡片下方的有效样本数。',
      }}
        before={minutes(base?.mean_seconds)} current={minutes(mean)} delta={delta} lower>
        <small>有效样本　当前 {demo?samples.length:remote?.metrics.measured_jobs??'—'}/{demo?rows.length:remote?.metrics.total_jobs??'—'} · 基线 {base?base.measured_jobs+'/'+base.total_jobs:'—'}</small>
      </OverviewMetric>
      <OverviewMetric title="GPU 平均使用率" icon={Cpu} tip={gpuTip}
        before={base?.gpu_utilization==null?'—':base.gpu_utilization+'%'} current={gpu==null?'—':gpu+'%'} deltaUnit=" 个百分点" delta={gpu!=null&&base?.gpu_utilization!=null?gpu-base.gpu_utilization:null} lower={false}>
        {remote?.metrics.gpu_source==='mock'&&<small>GPU 数据来源：模拟接口</small>}
      </OverviewMetric>
      <OverviewMetric title="排队时长 P50" icon={Timer} tip={{
        指标含义:'有有效排队记录的任务中，约一半任务的等待时间不超过该值。',
        计算公式:'单任务排队时长取平台累计排队秒数。P50 取有效时长的中位数，与基线的差值以分钟计。',
        作用:'判断典型任务能否更快开始运行。结合当前排队任务数，可观察积压情况。',
      }}
        before={minutes(base?.queue_p50_seconds)} current={minutes(queue)} deltaUnit=" 分钟" delta={queue!=null&&base?.queue_p50_seconds!=null?(queue-base.queue_p50_seconds)/60:null} lower/>
      <OverviewMetric title="有效弹性总次数" icon={Layers} tip={{
        指标含义:'所选集群在周期内发生、执行完成且调整前收益评估通过或探索评估已采纳的 DLRover 弹性事件。',
        计算公式:'总次数 = 各任务的有效调整次数之和。一次调整的多个阶段合计 1 次。例如，同一任务先扩容、后缩容，两次调整均有效时计 2 次。记录不完整时只计已确认事件，无法确认时显示「—」。',
        作用:'了解有效调整的频次，并通过「查看有效任务」定位发生调整的任务。',
      }}
        current={!demo?(remote?.metrics.effective_events==null?'—':remote.metrics.effective_events+' 次'):activityLoading||loadingJobs||jobsFailed||(partial&&effective===0)?'—':effective+' 次'}>
        <button className="row-link" onClick={()=>{setDetail(true);setFilter('effective');document.getElementById('overview-tasks')?.scrollIntoView({block:'nearest'});}}>查看有效任务 →</button>
      </OverviewMetric>
    </div>
    <div className="overview-trends">
      {valid?<GpuTrend demo={demo}
        current={{label:'当前周期',start,end,metrics:demo?{gpu_utilization:gpu}:remote?.metrics,markers}}
        baseline={baseline&&{
          label:names[baseline.kind],start:baseline.start,end:baseline.end,metrics:baseline.metrics,
          markers:demo?markers:baseline.metrics.gpu_markers??(baseline.kind==='disabled'?[]:undefined)
        }}/> : <section className="panel">请选择有效的时间范围</section>}
      <section className="panel queue-details">
      <h2>集群排队详情</h2>
      <div className="queue-summary">
        <p className="muted queue-subtitle">{demo?'周期结束时仍在排队的任务':'按北京时间自然日统计'}</p>
        <div className="queue-legend"><span>对比基线</span><span>当前周期</span></div>
      </div>
      {([['jobs','集群排队任务数','个'],['waitMinutes','排队总时长','分钟'],['gpus','排队等待总 GPU 数','张']] as const).map(([key,label,unit])=>{
        const previous=(demo||base?.queue_source===remote?.metrics.queue_source?base?.queue?.[key]:null)??null;
        const current=currentQueue?.[key]??null;
        const delta=change(previous,current);
        const maximum=Math.max(previous??0,current??0);
        return <div className="queue-metric" key={key}>
          <div className="queue-metric-heading"><strong>{label}</strong>
            <span className={comparisonTone(delta,true)}>{delta===null?'—':(delta<0?'↘ ':delta>0?'↗ ':'')+Math.abs(delta).toFixed(1)+'%'}</span>
          </div>
          {([['对比基线',previous],['当前周期',current]] as const).map(([period,value])=>
            <div className="queue-bar-row" key={period} aria-label={period+'，'+label+'，'+(value==null?'暂无数据':value+unit)}>
              <div aria-hidden="true">{value!=null&&<i style={{width:(maximum?value/maximum*100:0)+'%'}}/>}</div>
              <span>{value==null?'—':value.toLocaleString('zh-CN',{maximumFractionDigits:2})+' '+unit}</span>
            </div>)}
        </div>;
      })}</section></div>
    <section className="panel" id="overview-tasks"><div className="section-heading"><h2>任务明细</h2>{detail&&<div className="tabs" role="group" aria-label="任务明细筛选">{[['all','全部任务'],['adjusted','实际发生调整'],['effective','有效调整']].map(([k,v])=><button key={k} aria-pressed={filter===k} className={filter===k?'selected':''} onClick={()=>setFilter(k)}>{v}</button>)}</div>}<button className="row-link" aria-expanded={detail} onClick={()=>setDetail(!detail)}>{detail?'收起明细':'查看任务明细'}</button></div>
    {detail&&<div className="table-scroll"><table><thead><tr>{['任务名','任务类型','弹性开关','有效弹性记录','实测 JCT','操作'].map(v=><th key={v}>{v}</th>)}</tr></thead><tbody>{visible.map(j=>{
      const a=activity[j.uid];
      return <tr key={j.uid}><td>{j.name}</td><td>{j.job_type==='ElasticJob'?'弹性任务':j.job_type==='Common'?'普通任务':'待确认'}</td><td>{j.elasticity_enabled==null?'待确认':j.elasticity_enabled?'开启':'关闭'}</td><td>
        {a?.effective_records?.length ? a.effective_records.map(record=>
          <div key={record.id}>{dateTime(record.occurred_at)} · {{expand:'扩容',shrink:'缩容',other:'调整'}[record.type]}</div>
        ) : a?.effective ? '有效记录明细待补充' : a || j.job_type==='Common' ? '暂无有效记录' :
          demo && !(j.uid in activity) ? '读取中…' : '暂无关联记录'}
      </td><td>{minutes(j.actual_seconds)}</td><td>{j.job_type==='ElasticJob'?(demo||j.dlrover_uid)?<button className="row-link" onClick={()=>onJob(j)}>弹性分析</button>:'任务信息待同步':'—'}</td></tr>;
    })}</tbody></table>{!visible.length&&<p className="empty">{(demo?loadingJobs||activityLoading:cluster&&phase==='loading')?'正在加载任务…':(!demo&&phase==='error')?'低开平台任务数据暂不可用':demo&&jobsFailed?'作业列表暂不可用':'当前筛选下暂无任务'}</p>}</div>}</section>
    {open&&cluster&&<CreateBaseline key={JSON.stringify([cluster,pool])} demo={demo} initialKind={kind} cluster={cluster} pool={pool} start={start} end={end} onClose={()=>setOpen(false)} onSave={(b,savedCluster)=>{
      const savedKey=mode+':baseline:'+JSON.stringify([savedCluster,pool]);
      if(demo){
        const previous:Snapshot[]=JSON.parse(localStorage.getItem(savedKey+':items')||'[]');
        localStorage.setItem(savedKey+':items',JSON.stringify([b,...previous.filter(i=>i.id!==b.id)]));
      }
      localStorage.setItem(savedKey+':'+b.kind,b.id);
      setCluster(savedCluster);chooseKind(b.kind,savedKey);setRefreshList(n=>n+1);
      setOpen(false);
    }}/>}
  </div>;
}
