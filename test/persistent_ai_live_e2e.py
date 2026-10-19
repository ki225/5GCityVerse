"""Explicit 50 UE / five-cycle normal live E2E with per-request timing evidence.

Plan only unless --execute. Uses existing exact-scope normal fixture arming,
browser UI submission, native cleanup and independent private verification.
"""
import argparse
from collections import defaultdict
import json
import re
from pathlib import Path
import subprocess
import sys
import time
from urllib.parse import urlsplit
from urllib.request import Request,urlopen
from uuid import uuid4

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from test.ai100_live_e2e import (_normal_route,_release_fleet,_release_normal_fixture,
    _capture,_await_zero_resident,_wsl_path,_await_failed_round_cleanup)
from scripts.onprem.run_browser_ai100_e2e import case,capture_stage_screenshot
from scripts.onprem.run_browser_native_smoke import open_scenario_console
from scripts.onprem.run_browser_scenario_matrix import EVENTS

def save(path,value):
    path.write_text(json.dumps(value,indent=2,ensure_ascii=False),encoding='utf-8')

def append(path,value):
    with path.open('a',encoding='utf-8') as stream:stream.write(json.dumps(value,separators=(',',':'))+'\n')

def request(args,path,body=None,timeout=30):
    start,wall=time.perf_counter(),time.time()
    rid=uuid4().hex
    record=dict(startedAt=wall,method='POST' if body is not None else 'GET',path=urlsplit(path).path,requestId=rid)
    try:
        req=Request(args.api_url+path,data=json.dumps(body).encode() if body is not None else None,
            headers={'Content-Type':'application/json','X-CityVerse-Request-Id':rid})
        with urlopen(req,timeout=timeout) as response:
            record.update(status=response.status,ttfbMs=(time.perf_counter()-start)*1000,
                          serverTiming=response.headers.get('Server-Timing'))
            raw=response.read();record['bytes']=len(raw)
            return json.loads(raw)
    except Exception as exc:
        record.update(errorType=type(exc).__name__,status=getattr(exc,'code',None))
        raise
    finally:
        record['totalMs']=round((time.perf_counter()-start)*1000,3)
        append(args.output/'observer-http.jsonl',record)

def browser_timings(page,path):
    started={}
    page.on('request',lambda req:started.update({id(req):(time.perf_counter(),time.time())}))
    def done(req,failed=False):
        start,wall=started.pop(id(req),(time.perf_counter(),time.time()))
        parsed=urlsplit(req.url)
        response=req.response() if not failed else None
        append(path,dict(startedAt=wall,method=req.method,host=parsed.netloc,path=parsed.path,
            resourceType=req.resource_type,status=response.status if response else None,
            requestId=response.headers.get('x-cityverse-request-id') if response else None,
            serverTiming=response.headers.get('server-timing') if response else None,
            browserTiming=req.timing,totalMs=round((time.perf_counter()-start)*1000,3),failed=failed))
    page.on('requestfinished',lambda req:done(req))
    page.on('requestfailed',lambda req:done(req,True))

def execute(args,summary):
    from playwright.sync_api import sync_playwright,expect
    before=request(args,'/api/onprem/scenario-rounds/current?view=summary')
    assert before['lifecycle']['resourceState']=='released' and before['capabilities']['aiPolicy']
    assert request(args,'/api/onprem/scenario-rounds/queue')['entries']==[]
    _await_zero_resident(args,args.output)
    _capture('before',args.output,args)
    owner=None;last=None
    with sync_playwright() as playwright:
        browser=playwright.chromium.launch(headless=True,channel=args.browser_channel)
        page=browser.new_page(viewport={'width':1560,'height':1200})
        browser_timings(page,args.output/'browser-http.jsonl')
        errors=[];page.on('pageerror',lambda error:errors.append(str(error)))
        try:
            page.goto(args.ui_url+'/?operator-ai100=1');page.wait_for_load_state('networkidle')
            language=page.get_by_role('button',name=re.compile('English'))
            if language.count():language.click()
            deadline=time.monotonic()+180
            evidence=page.get_by_test_id('onprem-round-evidence').first
            while time.monotonic()<deadline:
                if (evidence.count() and evidence.get_attribute('data-round-id')==(before.get('roundId') or '')
                        and evidence.get_attribute('data-stage')==before['stage']):
                    break
                refresh=page.get_by_role('button',name='Check status again',exact=True)
                if refresh.count() and refresh.is_enabled():refresh.click()
                page.wait_for_timeout(3000)
            # A released round's old traffic is correctly stale. Submission
            # depends on loaded capabilities and release state, not fresh traffic.
            assert (evidence.get_attribute('data-round-id')==(before.get('roundId') or '')
                and evidence.get_attribute('data-stage')==before['stage']),'Browser has not loaded the current round'
            open_scenario_console(page,expect)
            page.locator('#scenario-baseline-ues').fill('0')
            wanted=case('mixed',50)
            for event in EVENTS:
                page.get_by_test_id('scenario-include-'+event).set_checked(wanted['events'][event]>0)
                if wanted['events'][event]:page.locator('#scenario-ues-'+event).fill(str(wanted['events'][event]))
            page.locator('input[name="onprem-strategy"][value="ai"]').check()
            expect(page.get_by_test_id('scenario-submit')).to_be_enabled(timeout=30000)
            page.route('**/api/onprem/scenario-rounds',_normal_route(args,'mixed',args.output/'normal-arm.json'))
            page.screenshot(path=str(args.output/'configured.png'),full_page=True)
            with page.expect_response(lambda r:r.request.method=='POST' and urlsplit(r.url).path=='/api/onprem/scenario-rounds',timeout=60000) as sent:
                page.get_by_test_id('scenario-submit').click()
            response=sent.value;posted=response.request.post_data_json;accepted=response.json()
            save(args.output/'intent.json',dict(status=response.status,request=posted,response=accepted,submission='rendered-ui'))
            assert response.status==202 and accepted.get('roundId') and posted['events']==wanted['events'],accepted
            owner=accepted['roundId'];summary['roundId']=owner;save(args.output/'summary.json',summary)
            observed=None;hold_sequence=None;held_at=None;stop_sent=False
            deadline=time.monotonic()+args.timeout
            while time.monotonic()<deadline:
                current=request(args,'/api/onprem/scenario-rounds/current?view=summary')
                last=current
                assert current['roundId']==owner
                life=current['lifecycle'];agent=current.get('agentRuntime') or {}
                phase=(current['stage'],agent.get('phase'),agent.get('cycle'),life['cyclesCompleted'],life['evaluationState'])
                if phase!=observed:
                    append(args.output/'stage-observations.jsonl',dict(observedAt=time.time(),monotonic=time.monotonic(),
                        roundId=owner,generation=current['generation'],sequence=current['sequence'],stage=current['stage'],
                        agentPhase=agent.get('phase'),cycle=agent.get('cycle'),lifecycle=life,counts=current.get('counts')))
                    capture_stage_screenshot(page,args.output,current,label='cycle-'+str(agent.get('cycle'))+'-'+current['stage']+'-'+str(agent.get('phase'))+'-'+str(life['cyclesCompleted']))
                    print(json.dumps(dict(stage=current['stage'],agent=agent.get('phase'),cycle=agent.get('cycle'),
                        completed=life['cyclesCompleted'],generation=current['generation'])),flush=True)
                    observed=phase
                if life['evaluationState']=='failed' or (current['stage']=='completed' and not stop_sent):
                    raise RuntimeError('Live evaluation failed before the explicit test stop')
                if life['evaluationState']=='completed' and hold_sequence is None:
                    assert life['cyclesCompleted']==5 and life['resourceState']=='held' and life['scenarioState']=='running'
                    hold_sequence=current['sequence'];held_at=time.monotonic()
                    save(args.output/'holding.json',current)
                if hold_sequence is not None and not stop_sent and time.monotonic()-held_at>=15:
                    assert current['stage']!='completed' and current['sequence']>hold_sequence
                    # The scenario has stayed alive after evaluation; stop only
                    # this confirmed owner. This is an explicit E2E action.
                    save(args.output/'test-stop.json',dict(roundId=owner,at=time.time(),reason='five-cycles-then-persistent-hold-observed'))
                    request(args,'/api/onprem/scenario-rounds/'+owner+'/cancel',{},timeout=30)
                    stop_sent=True
                if current['stage']=='completed':
                    assert stop_sent and current['cleanupStatus']=='verified' and life['evaluationState']=='completed'
                    final=request(args,'/api/onprem/scenario-rounds/current',timeout=60)
                    save(args.output/'cleanup.json',final)
                    assert final['roundId']==owner and final['lifecycle']['resourceState']=='released'
                    _release_fleet(args.output,args,final)
                    _release_normal_fixture(args.output,args,final)
                    _capture('after',args.output,args)
                    command=['wsl','-d',args.distro,'-u','root','--cd',_wsl_path(ROOT),'--exec',args.wsl_python,
                        'test/verify_persistent_ai.py','--receipts',_wsl_path(args.output),'--config',args.ai100_config,
                        '--config-sha256',args.ai100_config_sha256,'--round-db',args.fixture_round_db]
                    proof=subprocess.run(command,capture_output=True,text=True,timeout=120)
                    (args.output/'private-verifier.stdout.txt').write_text(proof.stdout,encoding='utf-8')
                    (args.output/'private-verifier.stderr.txt').write_text(proof.stderr,encoding='utf-8')
                    assert proof.returncode==0,'Private verifier rejected this round'
                    assert not errors,errors
                    summary.update(status='passed',proof=json.loads(proof.stdout),stoppedByTest=True)
                    page.screenshot(path=str(args.output/'completed.png'),full_page=True)
                    return
                page.wait_for_timeout(3000)
            raise TimeoutError('Persistent live E2E deadline exceeded')
        except BaseException as exc:
            summary.update(status='failed',errorType=type(exc).__name__,reason=str(exc),roundId=owner)
            if last:save(args.output/'last-observation.json',last)
            page.screenshot(path=str(args.output/'failure.png'),full_page=True)
            raise
        finally:
            save(args.output/'browser-errors.json',errors)
            browser.close()

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output',type=Path,required=True);p.add_argument('--execute',action='store_true')
    p.add_argument('--api-url',default='http://127.0.0.1:8000');p.add_argument('--ui-url',default='http://127.0.0.1:5173')
    p.add_argument('--ai100-config',required=True);p.add_argument('--ai100-config-sha256',required=True)
    p.add_argument('--fixture-round-db',required=True);p.add_argument('--fixture-ue-db',required=True)
    p.add_argument('--timeout',type=int,default=3600);p.add_argument('--distro',default='Ubuntu')
    p.add_argument('--wsl-python',default='/home/kiki/.venvs/5gcityverse-onprem/bin/python')
    p.add_argument('--kubectl',default='/usr/bin/kubectl');p.add_argument('--kubeconfig',default='/etc/kubernetes/admin.conf')
    p.add_argument('--context',default='kubernetes-admin@cityverse-wsl');p.add_argument('--namespace',default='free5gc-onprem')
    p.add_argument('--browser-channel',default='chrome');args=p.parse_args()
    args.output=args.output.resolve();args.output.mkdir(parents=True,exist_ok=False)
    (args.output/'browser').mkdir()
    args.ues=50;args.validation_track='normal'
    summary=dict(status='planned',startedAt=time.time(),ues=50,maximumCycles=5,validationTrack='normal')
    save(args.output/'summary.json',summary)
    if not args.execute:return 0
    summary['status']='running'
    save(args.output/'summary.json',summary)
    try:
        execute(args,summary)
    except BaseException as exc:
        summary.update(status='failed',errorType=type(exc).__name__,reason=str(exc))
        return 1
    finally:
        summary['finishedAt']=time.time();save(args.output/'summary.json',summary)
    return 0

if __name__=='__main__':raise SystemExit(main())
