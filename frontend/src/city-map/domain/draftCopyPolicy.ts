/**
 * When the editor may start the next draft as a copy of a frozen one ("settings survive the freeze").
 * A frozen draft is only a copy source once it is no longer on its way to a round: after a failed launch,
 * or after the round that ran has ended. While the submit flow is still running (freeze done, start not yet
 * sent), or right after its start was accepted and the backend has not yet reported the round, it is not.
 */
export interface DraftCopyInput {
  /** The backend says the system is editable (EDITING, answer is live). */
  editable:boolean
  /** The frozen draft (or last round) the next draft would be copied from. */
  source:string|null|undefined
  copiedFrom:string|null
  catalogReady:boolean
  pending:boolean
  uncertain:boolean
  /** The model is inside freeze -> submit -> start. */
  launching:boolean
  /** Start was accepted for this run and the system state has not left EDITING since. */
  startPendingFor:string|null
  /** The local draft is editable already, or the backend names another editable draft that must be loaded first. */
  hasEditableDraft:boolean
  mustLoad:boolean
}
export function draftCopySource(input:DraftCopyInput):string|null {
  const {editable,source,copiedFrom,catalogReady,pending,uncertain,launching,startPendingFor,hasEditableDraft,mustLoad}=input
  if(!editable||!source||copiedFrom===source||!catalogReady||pending||uncertain)return null
  if(launching||startPendingFor===source)return null
  if(hasEditableDraft||mustLoad)return null
  return source
}
