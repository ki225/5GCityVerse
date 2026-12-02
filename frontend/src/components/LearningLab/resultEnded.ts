/** Whether the result on screen belongs to a round that is over, read from the backend's own state before the data path.
 *
 * The system state names a round (scenario.roundId) only while that round is live; after a stop it is null even though the
 * observation feed may still answer for the finished round. So a retained result is "ended" when the backend is reachable and
 * names no round, or when the live feed has no data left. Without a retained result there is nothing to mark. */
export function resultEnded(input:{retained:boolean;systemLive:boolean;systemRoundId:string|null|undefined;hasObservation:boolean}):boolean {
  if(!input.retained)return false
  if(input.systemLive&&!input.systemRoundId)return true
  return !input.hasObservation
}
