import { useCityDemand } from '../../context/CityDemandContext'
import { useFormalIntent } from '../../context/FormalIntentContext'
import { useScenarioFlow } from '../../../onprem/components/OnpremRuntime/ScenarioFlowContext'
import { CityDemandWorkspace } from './CityDemandWorkspace'

/** City demands own new starts; historical state remains observable, never replayed. */
export function CityDemandConsole({phase,onNext}:{phase:'review'|'launch';onNext:()=>void}){
  const city=useCityDemand(),formal=useFormalIntent()!,flow=useScenarioFlow()
  const catalog=city?.caps?.cityAccessCatalog
  return <div className="space-y-4" data-testid="city-demand-console">
    {catalog?<CityDemandWorkspace cityRef={{cityId:catalog.cityId,revision:catalog.configRevision}}/>
      :<section role="status" className="rounded border p-3 text-sm"><p>等待可信城市配置；不以手填城市 ID 或 revision 建立需求。</p><button type="button" onClick={city?.refreshCatalog} className="min-h-10 rounded border px-3">更新城市配置</button></section>}
    <section className="rounded border border-amber-200 p-3 text-xs" data-testid="scenario-ai-not-configured">
      <p>情境啟動由上方已凍結需求交給情境啟動；實際進度與需求受理分開顯示，不使用舊群組啟動契約。</p>
      <p>取得情境實收後，可送出本輪 AI 決策請求。品質與連線保持的驗證結果會另列。</p>
    </section>
    {flow.reference&&<section className="rounded border p-3 text-xs"><p className="break-all">歷史運行情境：{flow.reference.roundId}。新草稿不修改此情境的既有流量。</p>{phase==='review'&&<button type="button" onClick={onNext} className="min-h-10 rounded border px-3">查看既有情境與停止控制</button>}</section>}
    {flow.uncertain&&<button type="button" disabled={flow.pending} onClick={()=>void flow.retry()} className="min-h-10 rounded border px-3 text-xs">核對歷史情境提交結果</button>}
    {formal.uncertain&&<p role="status" className="text-xs text-amber-800">舊版意圖提交結果待確認；保留原紀錄，不重送已汰舊契約。</p>}
    {(formal.submission||formal.uncertain)&&<button type="button" onClick={()=>formal.openWorkspace(formal.submission?.intent_id??'')} className="min-h-10 rounded border px-3 text-xs">查看歷史需求、操作與釋放</button>}
  </div>
}
