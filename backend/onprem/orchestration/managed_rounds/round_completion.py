"""Consume durable city release handoffs after scoped native proof readback."""

from backend.onprem.core.time_codec import iso_datetime
import hashlib
import json
from typing import Protocol

from backend.onprem.domain.intents.allocations import DemandReleaseProof
from backend.onprem.core.errors import RoundConflict
from backend.onprem.intents.application.execution import invoke


class NativeRoundReleaseVerifier(Protocol):
    async def verify(self, proof: DemandReleaseProof, *, command_id: str) -> bool:
        """Read back exact native traffic, policy, and admission release refs."""


class RoundCompletionConsumer:
    def __init__(self, allocation_repository, rounds, native_verifier: NativeRoundReleaseVerifier, *,
                 resident_population=None, resident_native_reader=None, generation_reader=None):
        if native_verifier is None or not callable(getattr(native_verifier, 'verify', None)):
            raise ValueError('Trusted native release verifier is required')
        self.allocation_repository = allocation_repository
        self.rounds = rounds
        self.native_verifier = native_verifier
        self.resident_population=resident_population
        self.resident_native_reader=resident_native_reader
        self.generation_reader=generation_reader

    async def _release_population(self,snapshot,proof):
        """Release only the verified original selection, preserving native residents."""
        if self.resident_population is None:
            # Legacy/test compositions do not own a fixed resident population.
            if snapshot.get('fixedPopulation'):
                raise RoundConflict('Trusted resident population release port required')
            return
        if type(proof) is not DemandReleaseProof or any(getattr(proof,k)!=snapshot.get(v) for k,v in
                (('round_id','roundId'),('allocation_id','allocationId'),('demand_id','demandId'))):
            raise RoundConflict('Typed original demand release proof required')
        fixed=snapshot.get('fixedPopulation') or {};owner=fixed.get('owner')
        if owner!=snapshot.get('requestId') or not fixed.get('allocations'):
            raise RoundConflict('Exact original resident selection required')
        native=self.resident_native_reader()
        plan=await invoke(native.released_plan,owner,snapshot['generation'])
        current=await invoke(self.generation_reader)
        selected={r['deviceId']:r for r in fixed['allocations']}
        if plan and plan.get('releaseMode') is None:
            effective=plan.get('records',[])
        else:
            raise RoundConflict('Unknown resident release mode')
        records={r['device']['device_id']:r for r in effective}
        allocated={r['device']['device_id']:r for r in (current or {}).get('allocation',[])}
        if (not plan or plan.get('phase')!='released' or plan.get('owner')!=owner
                or plan.get('generation')!=snapshot['generation']
                or not current or current['generation']!=snapshot['generation']
                or len(selected)!=len(fixed['allocations']) or len(records)!=len(effective)
                or set(selected)!=set(records)
                or any(records[d]!=allocated.get(d) or records[d]['supi']!=r['supi'] for d,r in selected.items())):
            raise RoundConflict('Verified resident generation or roster changed')
        reservation=await invoke(self.resident_population.reservation,owner)
        if not reservation or reservation.get('owner')!=owner or reservation.get('status') not in {'reserved','released'}:
            raise RoundConflict('Original resident selection lease is unavailable')
        fields=('deviceId','supi','networkScope','groupId')
        if reservation['status']=='reserved' and (len(reservation['allocations'])!=len(selected)
                or {tuple(r.get(k) for k in fields) for r in reservation['allocations']}!=
                   {tuple(r.get(k) for k in fields) for r in selected.values()}):
            raise RoundConflict('Original resident selection lease roster changed')
        await invoke(self.resident_population.release,owner,verified_device_ids=sorted(selected))
        after=await invoke(self.resident_population.reservation,owner)
        if not after or after.get('status')!='released' or after.get('allocations'):
            raise RoundConflict('Resident population release is not durable')

    async def reconcile_completed_population(self):
        """Settle an already confirmed original handoff locally; no native dispatch."""
        snapshot=await invoke(self.rounds.queries.live_snapshot)
        if snapshot.get('stage')!='completed' or snapshot.get('allocationMode')!='continuous':
            return None
        control=await invoke(self.rounds.authority.read)
        saved=snapshot.get('releaseProof') or {}
        idle = control.get('state') == 'idle' and all(control.get(k) is None for k in
                ('roundId','requestId','principalId','cityScope','queueId','pendingRoundId'))
        # The archived application-only branch below verifies a completed handoff
        # without making a release. A newer round may already own the same city.
        successor = (saved.get('applicationOnly') is True and control.get('state') != 'idle'
                     and bool(control.get('roundId'))
                     and control['roundId'] != snapshot['roundId']
                     and control.get('pendingRoundId') in (None, control['roundId'])
                     and all(control.get(k) for k in ('requestId','principalId','queueId')))
        if not idle and not successor:
            raise RoundConflict('Completed population recovery requires exact idle authority')
        if saved.get('applicationOnly') is True:
            # The city demand application handoff deliberately retains the resident PDU
            # and the city. No population lease or allocation outbox was issued.
            run=snapshot['roundId']
            handoff=snapshot.get('applicationHandoff') or {}
            who=handoff.get('identity') or {}
            command=saved.get('commandKey')
            if (snapshot.get('schemaVersion')!='cityverse.city-scenario-runtime/v1'
                    or snapshot.get('fixedPopulation') or not command or not who.get('principalId')
                    or who.get('commandKey')!=command or who.get('roundId')!=run):
                raise RoundConflict('Exact released application-only scenario required')
            terminal=await invoke(self.rounds.authority.read_application_handoff_completion,run,
                                  principal_id=who['principalId'],command_key=command)
            archived=await invoke(self.rounds.authority.read_control,run)
            receipts=handoff.get('receipts') or {}
            proofs=handoff.get('completionProofs') or []
            if (archived.get('handoff')!=handoff or terminal.get('applicationHandoff')!=handoff
                    or terminal.get('releaseProof')!=saved or not saved.get('resultId')
                    or saved['resultId']!=(receipts.get('results-saved') or {}).get('resultId')
                    or len(proofs)!=1 or proofs[0].get('scenarioRunId')!=run
                    or proofs[0].get('commandKey')!=command
                    or (proofs[0].get('applications') or {}).get('nativeAbsent') is not True
                    or (proofs[0].get('traffic') or {}).get('evidence',{}).get('native_absent') is not True
                    or not await invoke(self.rounds.queries.released_snapshot_matches,snapshot)
                    or await invoke(self.rounds.authority.read)!=control):
                raise RoundConflict('Completed application-only release evidence changed')
            return None
        if saved.get('schemaVersion')!='cityverse.round-release/v1' or snapshot.get('cleanupStatus')!='verified':
            raise RoundConflict('Completed population recovery lacks terminal proof')
        proof=DemandReleaseProof(snapshot['demandId'],snapshot['roundId'],snapshot['allocationId'],
            saved['evidenceRef'],iso_datetime(saved['observedAt'], normalize_z=False),saved['trafficStopRef'],
            saved['policyReleaseRef'],saved['admissionReleaseRef'],saved['leaseReleaseRef'])
        command=saved.get('roundCommandId')
        if command!=proof.lease_release_ref:
            raise RoundConflict('Completed population recovery command changed')
        async def verify():
            context=await invoke(self.allocation_repository.read_context,proof.allocation_id)
            matches=[o for o in context['outbox'] if o['command_id']==command]
            authority=await invoke(self.allocation_repository.release_authority_for_round,command)
            expected_payload=dict(schema_version='cityverse.round-completion/v1',allocation_id=proof.allocation_id,
                demand_id=proof.demand_id,round_id=proof.round_id,expected_sequence=snapshot['sequence']-1,
                release_proof=dict(evidence_ref=proof.evidence_ref,traffic_stop_ref=proof.traffic_stop_ref,
                    policy_release_ref=proof.policy_release_ref,admission_release_ref=proof.admission_release_ref,
                    lease_release_ref=proof.lease_release_ref,observed_at=proof.observed_at.isoformat()))
            if (len(matches)!=1 or matches[0].get('payload')!=expected_payload
                    or matches[0]['child_key']!='round_completion' or matches[0]['target']!='round-ledger'
                    or matches[0]['operation_id']!=authority['operation_id']
                    or authority['round_id']!=proof.round_id or authority['demand_id']!=proof.demand_id
                    or authority['allocation_id']!=proof.allocation_id
                    or authority['principal_id']!=context['allocation']['principal_id']
                    or authority['expected_round_sequence']!=snapshot['sequence']-1
                    or authority['round_command_id']!=command
                    or await invoke(self.rounds.queries.live_snapshot)!=snapshot
                    or await invoke(self.rounds.authority.read)!=control):
                raise RoundConflict('Completed population handoff lineage changed')
            if matches[0]['status'] in {'prepared','dispatched','unknown'}:
                if matches[0].get('receipt_ref') is not None:
                    raise RoundConflict('Pending completion carries a terminal receipt')
                pending=await invoke(self.allocation_repository.verify_round_completion_handoff,command)
                if (pending.get('command_id')!=command or pending.get('release_proof')!=proof
                        or pending.get('expected_sequence')!=snapshot['sequence']-1):
                    raise RoundConflict('Pending completed round handoff changed')
                return False
            if matches[0]['status']!='confirmed' or not matches[0].get('receipt_ref'):
                raise RoundConflict('Completed population handoff is not confirmed')
            await invoke(self.allocation_repository.verify_demand_release,proof)
            return True
        if not await verify():
            # Startup's next consume_pending call confirms this same child;
            # population release must not precede that authenticated replay.
            return None
        await self._release_population(snapshot,proof)
        await verify()
        return snapshot

    async def consume(self, command_id: str) -> dict:
        handoff = self.allocation_repository.verify_round_completion_handoff(command_id)
        if (not isinstance(handoff, dict) or handoff.get('command_id') != command_id
                or type(handoff.get('release_proof')) is not DemandReleaseProof):
            raise RoundConflict('Continuous round completion handoff is invalid')
        proof = handoff['release_proof']
        selected=await invoke(self.rounds.queries.live_snapshot,handoff['round_id'])
        if selected.get('stage')=='completed':
            # A crash may follow the round commit but precede the city outbox
            # confirmation. The original native release port accepts only the
            # cleaning snapshot; replaying it here would turn proven completion
            # into an unresolvable native read. Revalidate the durable child and
            # use RoundCommands.complete's exact, read-only completed branch.
            reader=getattr(self.allocation_repository,'release_authority_for_round',None)
            if not callable(reader):
                raise RoundConflict('Original native release command authority required')
            authority=await invoke(reader,command_id)
            if (not isinstance(authority,dict) or any(authority.get(k)!=v for k,v in (
                    ('round_command_id',command_id),('round_id',proof.round_id),
                    ('demand_id',proof.demand_id),('allocation_id',proof.allocation_id),
                    ('expected_round_sequence',handoff['expected_sequence'])))
                    or not authority.get('native_command_id')):
                raise RoundConflict('Completed native release command lineage changed')
            snapshot=self.rounds.commands.complete(
                handoff['round_id'],handoff['expected_sequence'],proof,
                allocation_repository=self.allocation_repository,round_command_id=command_id)
            await self._release_population(snapshot,proof)
        else:
            if (selected.get('stage')!='cleaning'
                    or selected.get('sequence')!=handoff['expected_sequence']):
                raise RoundConflict('Resident completion round sequence changed')
            if await self.native_verifier.verify(proof, command_id=command_id) is not True:
                raise RoundConflict('Native demand release evidence is not verified')
            await self._release_population(selected,proof)
            snapshot=self.rounds.commands.complete(
                handoff['round_id'],handoff['expected_sequence'],proof,
                allocation_repository=self.allocation_repository,round_command_id=command_id)
        receipt = {
            'round_id': snapshot['roundId'], 'sequence': snapshot['sequence'],
            'release_proof': snapshot['releaseProof'],
        }
        receipt_ref = 'round-completion-' + hashlib.sha256(
            json.dumps(receipt, sort_keys=True, separators=(',', ':')).encode()
        ).hexdigest()
        self.allocation_repository.confirm_outbox(command_id, receipt_ref=receipt_ref)
        self.allocation_repository.verify_demand_release(proof)
        return snapshot

    async def consume_pending(self) -> list[dict]:
        completed = []
        seen = set()
        for command in self.allocation_repository.outbox_pending():
            if command.get('target') != 'round-ledger' or command.get('child_key') != 'round_completion':
                continue
            command_id = command['command_id']
            if command_id in seen:
                raise RoundConflict('Duplicate round completion command identity')
            seen.add(command_id)
            completed.append(await self.consume(command_id))
        return completed
