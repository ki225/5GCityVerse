import { FormalIntentProgress } from './FormalIntentProgress';
import { useEffect, useState } from 'react';
import { CityNetworkMap } from '../../city-map/CityNetworkMap';
import { CityDemandConsole } from '../../city-map/components/demand/CityDemandConsole';
import { ScenarioLaunchProgress } from '../../city-map/components/scenario/ScenarioLaunchProgress';
import { ScenarioStopLog } from '../../city-map/components/scenario/ScenarioStopLog';
import { useFormalIntent } from '../../city-map/context/FormalIntentContext';
import { useOnpremScenario } from '../../onprem/components/OnpremRuntime/ScenarioContext';
import { ScenarioFlowProvider, useScenarioFlow } from '../../onprem/components/OnpremRuntime/ScenarioFlowContext';
import { NetworkAiPanel } from '../../onprem/components/OnpremRuntime/results/NetworkAiPanel';
import { CityMonitorProvider } from '../../city-map/context/CityMonitorContext';
import '../../city-map/styles/city-workspace.css';
import '../../city-map/styles/city-observability.css';
const STEPS = ['全城需求', '既有情境', '歷史執行與結果'] as const;
const STEP_HELP = ['編輯、保存與凍結逐 UE／服務需求', '查看既有情境；運行中不修改五類需求', '查看既有需求與歷史結果'] as const;
export function formalJourneyStep(_stage: string | undefined, operationStatus?: string, submitting = false): number {
  if (operationStatus === 'needs_definition') return 2;
  return operationStatus ? 3 : submitting ? 2 : 1;
}
export function LearningLab({ runtimeBusy }: {runtimeBusy: boolean}) {
  return <CityMonitorProvider><ScenarioFlowProvider><LearningWorkspace runtimeBusy={runtimeBusy}/></ScenarioFlowProvider></CityMonitorProvider>;
}
function LearningWorkspace({runtimeBusy}: {runtimeBusy: boolean}) {
  const adapter = useOnpremScenario()!, formal = useFormalIntent()!, flow = useScenarioFlow();
  const operation = formal.active?.latest_operation;
  const needsDefinition = operation?.status === 'needs_definition' || formal.active?.status === 'needs_definition';
  const [step, setStep] = useState(formal.submission ? 3 : 1);
  useEffect(() => { if (formal.submission) setStep(3); }, [formal.submission?.intent_id]);
  useEffect(() => { if (needsDefinition) setStep(flow.reference ? 2 : 1); }, [needsDefinition]);
  // Freshness controls submission; a transient read must not interrupt editing.
  useEffect(() => { if (step === 2 && (!flow.binding || flow.stopping || flow.cleanupFailed)) setStep(1); }, [flow.binding, flow.stopping, flow.cleanupFailed, step]);
  useEffect(() => { if (formal.editDemandRevision > 0) setStep(flow.reference ? 2 : 1); }, [formal.editDemandRevision]);
  return <div className="city-lab-shell bg-slate-50 text-slate-900"><main className="city-layout-main">
    {runtimeBusy && <p role="status" className="mb-3 rounded bg-amber-50 p-3 text-sm">網路變更進行中，請等待接入檢查。</p>}
    <div data-testid="learning-workspace" className="city-experiment-workspace"><CityNetworkMap/>
      <section className="city-flow-panel flex min-h-0 min-w-0 flex-col overflow-hidden rounded-2xl border border-slate-200 bg-white shadow-sm" aria-label="三階段城市實驗">
        <div className="city-flow-heading"><div><h2>城市服務實驗</h2><p>從城市需求，觀察網路服務成效</p></div><button type="button" onClick={() => formal.openWorkspace(formal.submission?.intent_id ?? '')}>需求紀錄</button></div>
        <nav className="city-flow-steps" aria-label="實驗步驟">
          {STEPS.map((label,index) => <button key={label} type="button" disabled={index === 1 ? !flow.reference : index === 2 && !formal.submission} title={STEP_HELP[index]} onClick={() => setStep(index+1)} aria-current={step === index+1 ? 'step' : undefined}><span className="city-flow-step-number">{index+1}</span><span>{label}</span></button>)}
        </nav>
        <div className="city-flow-content min-h-0 flex-1 overflow-y-auto">
          <FormalIntentProgress submission={formal.submission} intent={formal.active} observedAt={formal.activeObservedAt} now={adapter.now} error={formal.error} openWorkspace={formal.openWorkspace}/>
          {step === 1 && <ScenarioLaunchProgress/>}
          <ScenarioStopLog/>
          <div hidden={step === 3}><CityDemandConsole phase={step === 1 ? 'review' : 'launch'} onNext={() => { if (flow.reference) setStep(2); }}/></div>
          {needsDefinition && <p role="status" className="my-3 rounded bg-amber-50 p-3 text-xs">歷史 AI 需求需補充定義；城市情境命令尚未配置，不從此頁重送。</p>}
          <div hidden={step !== 3}><NetworkAiPanel currentRound={Boolean(flow.sameRound || formal.submission?.traffic_request_id === adapter.snapshot?.requestId)} onEditDemand={() => setStep(flow.reference ? 2 : 1)}/></div>
          {step !== 1 && (flow.reference || flow.queued) && <section className="experiment-launch-actions"><button type="button" data-testid="scenario-stop" disabled={flow.submitting || flow.stopping || flow.uncertain || (flow.cleanupFailed && !flow.cleanupRetryable)} onClick={() => void flow.stop()}>{flow.cleanupRetryable ? '重新確認並回收' : flow.cleanupFailed ? '資源回收失敗' : flow.stopping ? '正在停止並釋放資源…' : '停止情境與流量'}</button>{flow.error && <p role="alert">{flow.error}</p>}</section>}
        </div>
      </section>
    </div>
  </main></div>;
}
