/**
 * Whether the editor must read the draft the backend names (system state `scenario.draft`).
 * - EDITING: only when nothing is shown, or the shown draft is frozen and the named one is editable (refresh / another browser).
 * - a scenario is running (started from the UI or directly through the API): the named run replaces another run on screen,
 *   and a changed named revision of the shown run is read again, so the map never keeps an old draft.
 * Local unsaved edits are guarded by the model itself (loadDraft never replaces them).
 */
export interface NamedDraft {runId:string|null;revision:string|null;editable:boolean}
export interface LocalDraft {scenarioRunId:string;revision:string;editable:boolean}
export function namedDraftKey(named:NamedDraft|null|undefined):string|null {
  return named?.runId?named.runId+'@'+(named.revision??''):null
}
export function mustLoadNamedDraft(input:{systemState:string|undefined;named:NamedDraft|null|undefined;local:LocalDraft|null|undefined}):boolean {
  const {systemState,named,local}=input
  if(!systemState||systemState==='NO_CITY'||!named?.runId)return false
  if(local?.scenarioRunId===named.runId)return systemState!=='EDITING'&&Boolean(named.revision)&&local.revision!==named.revision
  if(systemState==='EDITING')return !local||(!local.editable&&named.editable)
  return true
}
