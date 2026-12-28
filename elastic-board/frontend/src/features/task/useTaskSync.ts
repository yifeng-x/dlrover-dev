import {useEffect, useRef, useState} from 'react';
import {z} from 'zod';
import {requestJson} from '../../api/http';

const schema = z.object({
  state:z.enum(['idle','running','done','failed']),
  last_success_at:z.number().nullable(),
  cached:z.boolean().optional(),
});
type SyncStatus = z.infer<typeof schema>;

export function useTaskSync(enabled:boolean, cluster:string, pool:string, historyDay:string, reload:()=>void) {
  const [status,setStatus]=useState<SyncStatus|null>(null);
  const [attempt,setAttempt]=useState(0);
  const forced=useRef(false);
  useEffect(()=>{
    if(!enabled){setStatus(null);return;}
    const controller=new AbortController();
    const signal=controller.signal;
    const force=forced.current;
    forced.current=false;
    const scope={cluster,resource_pool:pool,history_day:historyDay};
    const path='/api/v1/elastic/task-sync';
    let timer:ReturnType<typeof setTimeout>;
    let restarted=false;
    async function check(start:boolean){
      try{
        const result=start
          ? await requestJson('同步任务信息',path,{method:'POST',signal,headers:{'Content-Type':'application/json'},body:JSON.stringify({...scope,force})},body=>schema.parse(body))
          : await requestJson('查询同步进度',path+'?'+new URLSearchParams(scope),{signal},body=>schema.parse(body));
        if(signal.aborted)return;
        if(result.state==='idle'){
          if(!restarted){restarted=true;void check(true);return;}
          setStatus({state:'failed',last_success_at:null});
          return;
        }
        setStatus(result);
        if(result.state==='running')timer=setTimeout(()=>void check(false),750);
        else if(!result.cached)reload();
      }catch{
        if(!signal.aborted)setStatus(previous=>({state:'failed',last_success_at:previous?.last_success_at??null}));
      }
    }
    void check(true);
    return ()=>{controller.abort();clearTimeout(timer);};
  },[enabled,cluster,pool,historyDay,attempt,reload]);
  return {status, refresh:()=>{forced.current=true;setAttempt(n=>n+1);}};
}
