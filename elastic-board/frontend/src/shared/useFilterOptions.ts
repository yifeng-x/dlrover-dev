import {useEffect, useState} from 'react';
import {z} from 'zod';
import {requestJson} from '../api/http';

const schema = z.object({items:z.array(z.object({cluster:z.string(),resource_pools:z.array(z.string())}))});
export type FilterOptions = z.infer<typeof schema>['items'];

export function useFilterOptions(enabled:boolean, refresh:number, tab:string){
  const [options,setOptions]=useState<FilterOptions>([]);
  useEffect(()=>{
    if(!enabled){setOptions([]);return;}
    const controller=new AbortController();
    let timer:ReturnType<typeof setTimeout>;
    async function read(){
      try{
        const {items}=await requestJson('集群与资源池选项','/api/v1/elastic/filter-options',
          {signal:controller.signal},body=>schema.parse(body));
        if(!controller.signal.aborted)setOptions(items);
      }catch{
        // Keep the last usable selection if a refresh fails.
      }finally{
        if(!controller.signal.aborted)timer=setTimeout(read,15000);
      }
    }
    void read();
    return ()=>{controller.abort();clearTimeout(timer);};
  },[enabled,refresh,tab]);
  return enabled?options:[];
}
