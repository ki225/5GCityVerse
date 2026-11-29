"""Local bounded operational commands, without separate approval credentials."""
import json
import time
from backend.onprem.core.errors import ContractError

import asyncio
import os
from pathlib import Path
import stat

from backend.onprem.domain.intents.contracts import ServiceIntent
from backend.onprem.intents.application.execution import invoke



class LocalOperatorPort:
    def __init__(self,service,config,*,path_reader=None):
        if not isinstance(config,dict) or set(config)!= {'socket_path','command_directory','owner_id','target_ids'}:
            raise ContractError('operator_local_configuration_invalid')
        self.service,self.path_reader=service,path_reader
        self.path,self.directory=Path(config['socket_path']),Path(config['command_directory'])
        self.owner=config['owner_id'];self.targets=tuple(config['target_ids'])
        if (not isinstance(self.owner,str) or not self.owner or not isinstance(config['target_ids'],list)
                or not self.targets or len(self.targets)>64
                or any(not isinstance(t,str) or not t or len(t)>256 for t in self.targets)
                or len(set(self.targets))!=len(self.targets)
                or not self.path.is_absolute() or not self.directory.is_absolute()
                or self.path.parent!=self.directory or self.path.name!='operator.sock'):
            raise ContractError('operator_local_scope_invalid')
        self.server=None;self.lock=asyncio.Lock();self.socket_identity=None
        self.closing=False
        self.command_timeout_seconds=120

    async def start(self):
        info=self.directory.lstat()
        if not stat.S_ISDIR(info.st_mode) or self.directory.resolve()!=self.directory:
            raise ContractError('operator_private_directory_required')
        if self.path.exists() or self.path.is_symlink():
            raise ContractError('operator_socket_already_exists')
        self.server=await asyncio.start_unix_server(self.handle,path=str(self.path),limit=4096)
        os.chmod(self.path,0o600)
        self.socket_identity=self.path.lstat().st_ino

    async def close(self):
        self.closing=True
        if self.server:
            self.server.close();await self.server.wait_closed()
        async with self.lock:
            if self.socket_identity is not None and self.path.exists():
                info=self.path.lstat()
                if stat.S_ISSOCK(info.st_mode) and info.st_ino==self.socket_identity:
                    self.path.unlink()

    async def handle(self,reader,writer):
        started=time.monotonic()
        try:
            try:
                raw=await asyncio.wait_for(reader.readline(),5)
                if len(raw)>4096:
                    raise ContractError('operator_request_size_exceeded')
                request=json.loads(raw)
                async with self.lock:
                    result=await self._dispatch_drained(request)
                reply={'ok':True,'result':result}
            except (Exception,asyncio.CancelledError) as error:
                # Private diagnostics include a late durable result when timeout
                # or cancellation waited for a thread-backed commit to finish.
                try:self._private_failure(error,started)
                except (OSError,ContractError):pass
                if isinstance(error,asyncio.CancelledError):raise
                reply={'ok':False,'error':'operator_request_rejected'}
            writer.write(json.dumps(reply,allow_nan=False).encode()+b'\n')
            await writer.drain()
        finally:
            writer.close();await writer.wait_closed()

    async def _dispatch_drained(self,request):
        timeout=self.command_timeout_seconds
        if isinstance(request,dict) and request.get('operation') in {'capture_nf_capacity', 'measure_nf_resize'}:
            deadline=(request.get('payload') or {}).get('deadline')
            import math
            if type(deadline) not in (int,float) or not math.isfinite(deadline):
                raise ContractError('operator_nf_deadline_invalid')
            remaining=deadline-self.service.clock()
            if remaining>600:raise ContractError('operator_nf_deadline_invalid')
            # The five seconds are IPC/draining tolerance, never native budget.
            timeout=max(5,remaining+5)
        command=asyncio.create_task(self.dispatch(request))
        try:
            return await asyncio.wait_for(asyncio.shield(command),timeout)
        except BaseException as error:
            # Cancellation cannot kill invoke(to_thread). Keep both this command
            # lock and dispatch's attachment guard alive until all work returns.
            while not command.done():
                try:await asyncio.shield(command)
                except asyncio.CancelledError:continue
                except Exception:break
            if not command.cancelled():
                try:
                    actual=command.result()
                    error.operator_result={k:v for k,v in actual.items() if k in (
                        'operation_id','intent_id','status','registry_revision','profile_id')}
                except Exception as actual_error:
                    error.operator_result={'error_type':type(actual_error).__name__}
            raise

    def _private_failure(self,error,started):
        """Operator-only diagnosis; never serialize exception data to a client."""
        # Fixed class/site/code only; no locals, native bodies or session IDs.
        # __context__ remains useful even for an exception raised from None.
        from pathlib import Path
        import re
        causes, seen, current = [], set(), error
        while current is not None and id(current) not in seen and len(causes) < 8:
            seen.add(id(current))
            sites, summaries, tb = [], [], current.__traceback__
            while tb is not None:
                sites.append(dict(file=Path(tb.tb_frame.f_code.co_filename).name,
                    function=tb.tb_frame.f_code.co_name,line=tb.tb_lineno))
                if (Path(tb.tb_frame.f_code.co_filename).name == 'city_workload_observation.py'
                        and tb.tb_frame.f_code.co_name == 'native_city_bindings'):
                    # A failed capture may already have collapsed its original
                    # exception into immutable collection issue codes. Retain
                    # only those codes and producer names, never their payload,
                    # scope, keys, revision or descriptive message.
                    snapshot = tb.tb_frame.f_locals.get('snapshot')
                    codes = [getattr(issue,'code',None) for issue in getattr(snapshot,'collection_issues',())]
                    source_codes = [issue.reason for issue in getattr(snapshot,'collection_issues',())
                        if getattr(issue,'field_path',None) == '$.resource_census'
                        and type(getattr(issue,'reason',None)) is str
                        and re.fullmatch('[a-z][a-z_]{0,119}',issue.reason)]
                    sources = [getattr(receipt,'source',None) for receipt in getattr(snapshot,'collection_receipts',())
                        if getattr(receipt,'completeness',None) != 'complete']
                    token = lambda value: type(value) is str and re.fullmatch('[a-z][a-z0-9_/-]{0,119}',value)
                    summaries.append(dict(collectionIssueCodes=sorted({c for c in codes if token(c)})[:32],
                        sourceIssueCodes=sorted(set(source_codes))[:32],
                        incompleteSources=sorted({s for s in sources if token(s)})[:32]))
                tb = tb.tb_next
            code = str(current)
            causes.append(dict(exceptionClass=type(current).__name__,sites=sites[-12:],
                **(dict(code=code) if re.fullmatch('[a-z][a-z_]{0,119}',code) else {}),
                **(dict(captureSummaries=summaries) if summaries else {})))
            current = current.__cause__ or current.__context__
        path=self.directory/'operator-failures.jsonl'
        fd=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_APPEND|os.O_NOFOLLOW|os.O_NONBLOCK,0o600)
        try:
            info=os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode)
                    or info.st_size>1024*1024):
                raise ContractError('operator_private_file_required')
            os.write(fd,(json.dumps({'at':time.time(),'duration_seconds':time.monotonic()-started,
                'type':type(error).__name__,'detail':(str(error) if
                    re.fullmatch('[a-z][a-z_]{0,119}',str(error)) else type(error).__name__),
                'drained_result':getattr(error,'operator_result',None), 'causes':causes},allow_nan=False)+'\n').encode())
        finally:os.close(fd)

    async def dispatch(self,request):
        if (not isinstance(request,dict) or set(request)!= {'schema','operation','owner_id','payload'}
                or request['schema']!='cityverse.operator-command/v1' or request['owner_id']!=self.owner
                or self.service.closed or self.closing):
            raise ContractError('operator_command_scope_invalid')
        if request['operation']=='publish_calibration':
            from backend.onprem.storage.journals.calibration import PathCalibration
            value=request['payload']
            if (not isinstance(value,dict) or set(value)!= {'intent_id','intent_revision','scenario_binding','profile','expected_registry_revision'}
                    or type(value.get('intent_revision')) is not int or value['intent_revision']<1
                    or self.path_reader is None):
                raise ContractError('operator_calibration_scope_invalid')
            from backend.onprem.domain.intents.attachment_contracts import validate_binding
            validate_binding(value['scenario_binding'])
            profile=PathCalibration(**value['profile'])
            evidence,_=profile.load(self.service.clock())
            if evidence['target_id'] not in self.targets:
                raise ContractError('operator_calibration_target_not_approved')
            current=await self.service.get(value['intent_id'],self.owner)
            self._quiescent(current)
            intent=ServiceIntent.from_dict({k:v for k,v in current.items() if k in ServiceIntent.__dataclass_fields__})
            if intent.revision!=value['intent_revision'] or not intent.is_active(self.service.clock()):
                raise ContractError('operator_calibration_intent_changed')
            held=await invoke(self.service.repository.intent_scenario_attachment,intent.intent_id,self.owner)
            if held!=value['scenario_binding'] or self.service.scenario_adapter is None:
                raise ContractError('operator_calibration_attachment_changed')
            async with self.service.scenario_adapter.attachment_guard(held,self.owner):
                if await invoke(self.service.repository.intent_scenario_attachment,intent.intent_id,self.owner)!=held:
                    raise ContractError('operator_calibration_attachment_changed')
            snapshot=await self.service._snapshot(intent)
            async with self.service.scenario_adapter.attachment_guard(held,self.owner):
                current=await self.service.get(intent.intent_id,self.owner)
                self._quiescent(current)
                if (current['revision']!=intent.revision or
                        await invoke(self.service.repository.intent_scenario_attachment,intent.intent_id,self.owner)!=held):
                    raise ContractError('operator_calibration_attachment_changed')
                revision=await invoke(self.path_reader.publish_calibration,profile,snapshot.sessions,
                                      expected_registry_revision=value['expected_registry_revision'])
            return {'registry_revision':revision,'profile_id':profile.profile_id}
        if request['operation']=='capture_calibration':
            from backend.onprem.operations.calibration.nf import capture_path_calibration
            from uuid import UUID
            value=request['payload']
            if (not isinstance(value,dict) or set(value)!= {'intent_id','intent_revision','scenario_binding','target_id','capture_id'}
                    or type(value.get('intent_revision')) is not int or value['intent_revision']<1
                    or self.path_reader is None or value['target_id'] not in self.targets
                    or not isinstance(value['capture_id'],str) or str(UUID(value['capture_id']))!=value['capture_id']):
                raise ContractError('operator_calibration_capture_scope_invalid')
            from backend.onprem.domain.intents.attachment_contracts import validate_binding
            validate_binding(value['scenario_binding'])
            current=await self.service.get(value['intent_id'],self.owner)
            self._quiescent(current)
            if current['revision']!=value['intent_revision']:
                raise ContractError('operator_calibration_intent_changed')
            held=await invoke(self.service.repository.intent_scenario_attachment,value['intent_id'],self.owner)
            if held!=value['scenario_binding'] or self.service.scenario_adapter is None:
                raise ContractError('operator_calibration_attachment_changed')
            output=self.directory/('capture-'+value['capture_id'])
            output.mkdir(mode=0o700,exist_ok=False)
            result=await capture_path_calibration(self.service.scenario_adapter.context,self.service,self.path_reader,
                target_id=value['target_id'],intent_id=value['intent_id'],owner=self.owner,
                output_private_directory=output)
            return {'profile':vars(result['profile']),'expected_registry_revision':result['expected_registry_revision'],
                    'scenario_binding':result['scenario_binding'],'intent_id':value['intent_id'],
                    'intent_revision':value['intent_revision'],'traffic_action_id':result['traffic_action_id']}
        if request['operation']=='capture_nf_capacity':
            from backend.onprem.operations.calibration.nf import capture_nf_capacity
            return await capture_nf_capacity(self,request['payload'])
        if request['operation']=='measure_nf_resize':
            from backend.onprem.operations.calibration.nf import measure_nf_resize
            return await measure_nf_resize(self,request['payload'])
        raise ContractError('operator_operation_not_supported')

    def _quiescent(self,current,*,replay=False):
        latest=current.get('latest_operation') or {}
        # Unknown nonempty pending_* markers also fail closed: adding a new
        # durable native phase must never accidentally enable local writes.
        pending=any(value for key,value in latest.items() if key.startswith('pending_') or key in {
            'uncertain_action','qos_removals','prepared_session_admissions'})
        if pending or not replay and (latest.get('status')!='completed' or self.service.tasks):
            raise ContractError('operator_requires_quiescent_service')


def main(argv=None):
    """Dispatch the existing offline operator commands."""
    import sys
    from backend.onprem.intents.interfaces.resource_configuration import resource_configuration_main, nf_source_main
    from backend.onprem.operations.calibration.nf import main as calibrate_nf
    arguments = list(sys.argv[1:] if argv is None else argv)
    commands = {'resource-config': resource_configuration_main, 'bind-nf': nf_source_main,
                'calibrate-nf': calibrate_nf}
    if not arguments or arguments[0] not in commands:
        raise SystemExit('Usage: python -m backend.onprem.intents.interfaces.operator resource-config|bind-nf|calibrate-nf ...')
    return commands[arguments[0]](arguments[1:])


if __name__ == '__main__':
    main()
