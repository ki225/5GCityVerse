#!/usr/bin/env python3
"""Start compiled controllers and native backend/frontend under owned records.

Requires explicit private operator configuration; does not create UEs/traffic.
"""
import argparse,hashlib,json,os,shlex,subprocess,sys
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2];sys.path.insert(0,str(ROOT/'scripts/onprem'))
sys.path.insert(0,str(ROOT))
import service_launcher as launcher
from backend.onprem.operations.deployment.native_teardown_configuration import private_json,bind_environment
from backend.onprem.intents.upf_controller import NativeSmfUpfClient

def process_identity(record):
 return {key:record[key] for key in ('pid','pgrp','start_ticks','boot_id')}

def main():
 p=argparse.ArgumentParser(description=__doc__)
 for name in ('control-directory','operator-environment','backend-arguments'):p.add_argument('--'+name,required=True,type=Path)
 p.add_argument('--bootstrap-directory',type=Path,default=Path('/var/lib/cityverse/operator-native'))
 p.add_argument('--frontend-directory',type=Path,default=ROOT/'frontend');p.add_argument('--state-file',type=Path,default=ROOT/'.tmp/onprem/runtime.json')
 p.add_argument('--backend-source-root',type=Path,help='Optional immutable private source snapshot root (or operator environment CITYVERSE_NATIVE_BACKEND_SOURCE_ROOT)')
 a=p.parse_args();C=a.control_directory;B=a.bootstrap_directory
 if not C.is_absolute() or C.is_symlink() or C.stat().st_mode&0o077:p.error('Private compiled control directory required')
 if a.state_file.exists():p.error('Stop the owned existing application record first')
 record=B/'controller-processes.json'
 if record.exists() and any(launcher.owned(process_identity(v)) for v in json.loads(record.read_text()).values() if isinstance(v,dict) and 'pid' in v):p.error('Controllers already running')
 env=json.loads(a.operator_environment.read_text());args=json.loads(a.backend_arguments.read_text())
 if not isinstance(env,dict) or not all(isinstance(k,str) and isinstance(v,str) for k,v in env.items()) or not isinstance(args,list) or not all(isinstance(v,str) for v in args):p.error('Invalid operator environment/argument template')
 upf=json.loads((C/'upf-controller.json').read_text());config=C/'intent-config.json'
 env.pop('CITYVERSE_INTENT_WRITE_TOKEN',None)
 def get(*parts):
  return json.loads(subprocess.check_output(['kubectl','--kubeconfig','/etc/kubernetes/admin.conf','--context',upf['context'],'-n',upf['namespace'],'get',*parts,'-o','json'],text=True,timeout=45))
 active=NativeSmfUpfClient(upf['smf_origin']).active_inventory()
 bind_environment(C,env,get=get,active=active,profile=private_json(config)['ue_device_profile'])
 env.update(KUBECONFIG='/etc/kubernetes/admin.conf',CITYVERSE_INTENT_CONFIG_FILE=str(config),CITYVERSE_INTENT_CONFIG_SHA256=hashlib.sha256(config.read_bytes()).hexdigest())
 source=a.backend_source_root or Path(env.get('CITYVERSE_NATIVE_BACKEND_SOURCE_ROOT',str(ROOT)))
 required_sources=('scripts/onprem/start_native_backend.py','backend/onprem/api/server.py','backend/onprem/operations/deployment/native_teardown_configuration.py','archive/legacy/operations/recovery/gen13_round_owned_ue_stop.py')
 if not source.is_absolute() or not all((source/file).is_file() for file in required_sources):p.error('Backend source root is incomplete (including startup recovery dependency)')
 args[:2]=[sys.executable,str(source/'scripts/onprem/start_native_backend.py')]
 for flag,value in (('--context',upf['context']),('--namespace',upf['namespace']),('--backend-local-port','8000')):
  if flag not in args:p.error('Native template missing '+flag)
  args[args.index(flag)+1]=value
 required={'--enable-mutations','--enable-traffic','--enable-scenario-rounds','--enable-smf-inventory','--native-service-forwards','--policy-forwards'}
 if not required.issubset(args):p.error('Native scenario/traffic/inventory flags must be explicit in operator arguments')
 os.umask(0o077)
 def write(name,value):
  path=C/name
  with os.fdopen(os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600),'w') as f:f.write(value)
 write('environment.json',json.dumps(env));write('backend-argv.json',json.dumps(args))
 script='''import hashlib,json,os,pathlib,sys
B=pathlib.Path(__file__).parent;e=json.loads((B/'environment.json').read_text());args=json.loads((B/'backend-argv.json').read_text())
assert hashlib.sha256(pathlib.Path(e['CITYVERSE_INTENT_CONFIG_FILE']).read_bytes()).hexdigest()==e['CITYVERSE_INTENT_CONFIG_SHA256']
assert hashlib.sha256(pathlib.Path(e['CITYVERSE_ONPREM_NATIVE_TEARDOWN_CONFIG_FILE']).read_bytes()).hexdigest()==e['CITYVERSE_ONPREM_NATIVE_TEARDOWN_CONFIG_SHA256']
e.update({k:v for k,v in os.environ.items() if k in ('CITYVERSE_CORS_ORIGINS','CITYVERSE_HOST','CITYVERSE_PORT','OPENAI_API_KEY','OPENAI_MODEL','PATH')})
os.execve(args[0],args,e)
'''
 write('launch-backend.py',script)
 processes=[];records={};app_started=False;controller_env=dict(os.environ,KUBECONFIG=env['KUBECONFIG'],CITYVERSE_PYTHON=sys.executable)
 logs=C/'logs';logs.mkdir(mode=0o700)
 try:
  for kind,file,port in (('upf','upf-controller.json',28101),('applications','application-controller.json',28102)):
   digest=hashlib.sha256((C/file).read_bytes()).hexdigest();argv=['bash',str(source/'scripts/onprem/start-resource-controllers.sh'),kind,str(C/file),digest,str(port)]
   subprocess.run(argv+['--check-only'],env=controller_env,cwd=source,check=True)
   process,identity=launcher.launch(shlex.join(argv),source,controller_env,logs,kind);processes.append(process)
   records[kind]={**identity,'port':port,'config_sha256':digest}
  records['workspace']=str(source);launcher.write_state(record,records)
  command='exec '+shlex.join([sys.executable,str(C/'launch-backend.py')])
  frontend='cd '+shlex.quote(str(a.frontend_directory))+' && npm run build && exec npm run start'
  subprocess.run([sys.executable,str(ROOT/'scripts/onprem/service_launcher.py'),'start','--state-file',str(a.state_file),'--backend-command',command,'--frontend-command',frontend,'--readiness-timeout','180'],cwd=ROOT,check=True)
  app_started=True
  subprocess.run([sys.executable,str(ROOT/'scripts/onprem/initialize-native-empty.py'),'--receipt',str(C/'empty-initialization-receipt.json')],cwd=ROOT,check=True,timeout=120)
 except BaseException:
  if app_started:
   subprocess.run([sys.executable,str(ROOT/'scripts/onprem/service_launcher.py'),'stop','--state-file',str(a.state_file)],cwd=ROOT,check=False)
  for identity in records.values():
   if isinstance(identity,dict) and 'pid' in identity:launcher.stop_record(process_identity(identity))
  records['status']='stopped';launcher.write_state(record,records);raise
 print(json.dumps({'frontend_url':'http://127.0.0.1:5173/','backend_url':'http://127.0.0.1:8000/','state_file':str(a.state_file),'controller_record':str(record),'native_config_sha256':env['CITYVERSE_INTENT_CONFIG_SHA256'],'ue_or_traffic_submitted':False}))
if __name__=='__main__':main()
