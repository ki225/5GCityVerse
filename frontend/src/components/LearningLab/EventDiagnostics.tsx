import {CityDiscussionView} from '../../city-map/components/scenario/CityDiscussionView'
import type {WorkspaceState} from '../../city-map/domain/cityDemandWorkspaceModel'
import type {ScenarioAdapter} from '../../onprem/components/OnpremRuntime/ScenarioContext'
import {IntentVerificationSummary} from '../../onprem/components/OnpremRuntime/results/IntentVerificationSummary'
import {NetworkDiagnostics,ResourceChangeSummary} from '../../onprem/components/OnpremRuntime/results/NetworkAiPanel'
import type {DiscussionView} from '../../services/intent/discussion'
import type {ServiceIntentView} from '../../services/intent/intents'

export default function EventDiagnostics({adapter,intent,discussion,state}:{
  adapter:ScenarioAdapter
  intent:ServiceIntentView|null
  discussion:DiscussionView|undefined
  state:Pick<WorkspaceState,'executionReadiness'|'discussionBlocker'>
}){
  return <>
    <CityDiscussionView view={discussion}/>
    <pre>{JSON.stringify({readiness:state.executionReadiness,blocker:state.discussionBlocker},null,2)}</pre>
    {intent && <><IntentVerificationSummary intent={intent} now={adapter.now}/><ResourceChangeSummary intent={intent} now={adapter.now}/></>}
    <NetworkDiagnostics adapter={adapter}/>
  </>
}
