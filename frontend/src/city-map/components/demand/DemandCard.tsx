import {useEffect,useRef} from 'react'
import type {CityDemand} from '../../domain/demand'

/** Map selection is a location view, not a second service-demand writer. */
export function DemandCard({row,onClose}:{row:CityDemand;onClose:()=>void}){
  const close=useRef<HTMLButtonElement>(null)
  useEffect(()=>{
    close.current?.focus({preventScroll:true})
    const key=(event:KeyboardEvent)=>{if(event.key==='Escape')onClose()}
    window.addEventListener('keydown',key)
    return()=>window.removeEventListener('keydown',key)
  },[onClose])
  return <section className="city-infra-card city-demand-card" role="dialog" aria-label="地點資訊" data-testid="city-demand-card">
    <header className="city-infra-header"><div><h2>{row.label}</h2></div><button ref={close} type="button" onClick={onClose} aria-label="關閉地點資訊">×</button></header>
    <div className="city-infra-content"><p>({row.sourceLocation.position.x.toFixed(2)}, {row.sourceLocation.position.y.toFixed(2)}) m</p>
      <p>服務需求請使用右側「全城服務需求」，從伺服器核准的 UE 名冊選取；點選建築不會新增 UE、改動其位置或啟動流量。</p>
      <p>舊群組 UE 數量及 UL／DL 雙速率編輯已汰除。目標速率只能使用所選 profile 允許的單一參數。</p>
    </div>
  </section>
}
