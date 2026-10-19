"""Read-only WSL verifier for a stopped five-cycle, no-write live scenario."""
import argparse
import json
import sqlite3
from contextlib import closing
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

def export_timings(folder,journal,round_id,generation,round_db):
    fields=('kind','role','phase','cycle','turn','tool','status','code','model','response_id','call_id',
            'at','started_at','ended_at','duration_ms')
    path=journal.with_name(journal.stem+'.graph-evidence.db')
    with closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True,timeout=2)) as db:
        events=[json.loads(r[0]) for r in db.execute('SELECT value FROM graph_events WHERE thread_id=? ORDER BY ordinal',
                                                     (f'{round_id}:{generation}',))]
    timings=[{k:e[k] for k in fields if k in e} for e in events]
    (folder/'graph-timings.json').write_text(json.dumps(timings,indent=2))
    with closing(sqlite3.connect(round_db.resolve().as_uri()+'?mode=ro',uri=True,timeout=2)) as db:
        row=db.execute('SELECT snapshot FROM rounds WHERE round_id=?',(round_id,)).fetchone()
    windows=[]
    for action in json.loads(row[0])['actions']:
        for checkpoint in action.get('workerDiagnostics',{}).get('checkpoints',[]):
            windows.append(dict(actionId=action['id'],stage=action.get('stage'),shardIndex=action.get('shardIndex'),
                phase=checkpoint.get('phase'),phaseSpans=checkpoint.get('phaseSpans'),
                observerNow=checkpoint.get('observerNow'),finishedAt=action.get('finishedAt'),
                wrapperTimes={key:checkpoint.get(key) for key in (
                    'startedAtMin','startedAtMax','finishedAtMin','finishedAtMax',
                    'receiverStartedAtMin','receiverStartedAtMax','receiverFinishedAtMin','receiverFinishedAtMax')},
                finerPhaseTimingStatus='available' if checkpoint.get('phaseSpans') else 'not_recorded_by_worker'))
    (folder/'native-window-timings.json').write_text(json.dumps(windows,indent=2))
    return dict(graphTimingRecords=len(timings),nativeTimingRecords=len(windows))

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--receipts',type=Path,required=True)
    parser.add_argument('--config',type=Path,required=True)
    parser.add_argument('--config-sha256',required=True)
    parser.add_argument('--round-db',type=Path,required=True)
    parser.add_argument('--timing-only',action='store_true',help='Export metadata even if evaluation is ongoing or failed')
    args=parser.parse_args()
    from scripts.onprem.verify_ai100_e2e import (configured_journal,read_graph_evidence,
        read_qer_journal,verify_graph_evidence,_verify_normal)
    from backend.onprem.evidence.batch_receipts import hydrate
    from backend.onprem.validation.normal import read_normal_receipt
    folder=args.receipts
    journal=configured_journal(args.config,args.config_sha256)
    if args.timing_only:
        latest=json.loads((folder/'stage-observations.jsonl').read_text().splitlines()[-1])
        print(json.dumps(export_timings(folder,journal,latest['roundId'],latest['generation'],args.round_db)))
        return
    cleanup=json.loads((folder/'cleanup.json').read_text())
    intent=json.loads((folder/'intent.json').read_text())
    held=json.loads((folder/'holding.json').read_text())
    life=cleanup['lifecycle']
    assert cleanup['roundId']==held['roundId']==intent['response']['roundId']
    assert cleanup['requestId']==intent['request']['requestId']
    assert cleanup['allocation']['total']==50 and cleanup['allocation']['events']==intent['request']['events']
    assert cleanup['cleanupStatus']=='verified' and cleanup['stage']=='completed'
    assert life['evaluationState']=='completed' and life['resourceState']=='released' and life['cyclesCompleted']==5
    assert held['lifecycle']['scenarioState']=='running' and held['lifecycle']['resourceState']=='held'
    with closing(sqlite3.connect(args.round_db.resolve().as_uri()+'?mode=ro',uri=True)) as db:
        row=db.execute('SELECT snapshot,released FROM rounds WHERE round_id=?',(cleanup['roundId'],)).fetchone()
        assert row and row[1]==1
        native=hydrate(db,json.loads(row[0]))
    for key in ('roundId','generation','sequence','requestId','allocation','actions','perUe','releaseProof','cleanupStatus','executionOutcome'):
        assert native[key]==cleanup[key], key
    metadata=export_timings(folder,journal,cleanup['roundId'],cleanup['generation'],args.round_db)
    actions,reads=read_qer_journal(journal,cleanup['roundId'])
    graph=read_graph_evidence(journal,cleanup['roundId'],cleanup['generation'],include_artifacts=True)
    events=graph['events']
    assert not any(e.get('status')=='failed' for e in events)
    assert graph['state']['cycle']==5 and len(graph['outcomes'])==5
    # Role/model/tool timings share the audit stream. The role provenance
    # verifier consumes genuine tool events, not unrelated decision metadata.
    graph['events']=[e for e in events if e.get('kind') in {None,'tool'} and e.get('tool')]
    record=read_normal_receipt(journal,cleanup['requestId'])
    assert record['state']=='released'
    restoration=next(a for a in cleanup['actions'] if a['kind']=='adaptive_qer_cleanup')
    assert restoration['cleanupVerified'] and not restoration['reconciliationRequired']
    proof=_verify_normal(cleanup,actions,reads,graph['outcomes'],restoration,record['claim'],args.config_sha256)
    proof.update(verify_graph_evidence(cleanup,actions,graph,validation_track='normal',native_reads=reads))
    proof.update(status='passed',evaluationCycles=5,persistentHoldingVerified=True,
                 **metadata,qerEffectClaimed=False)
    (folder/'verification.json').write_text(json.dumps(proof,indent=2))
    print(json.dumps(proof))

if __name__=='__main__':
    main()
