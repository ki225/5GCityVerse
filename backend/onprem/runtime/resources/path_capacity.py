from backend.onprem.core.time_codec import NO_SKEW_WINDOW, age_fresh, is_fresh
from backend.onprem.storage.core.connection import open_db
from backend.onprem.storage.core import sql_intent as sql_records
from backend.onprem.storage.core.sql import execute as execute_statement
from backend.onprem.domain.intents.contracts import spaced_json_digest
from copy import deepcopy
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
import json
import math
import re
from pathlib import Path
import time
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.capacity.path_calibration import evidence_directions
from backend.onprem.storage.journals.calibration import PathCalibration
from backend.onprem.domain.capacity.path_calibration import calibration_cohort, current_envelope_clocks, hardware_identity, native_identity, native_snssai, nf_fingerprint


class NativePathHardwareReader:
    """Current node/Pod identities from the fixed native NF client's own scope."""
    def __init__(self, client, targets, *, clock=time.time, maximum_read_seconds=8,resolve_target=None):
        self.client,self.targets,self.clock=client,deepcopy(dict(targets)),clock
        self.resolve_target=resolve_target
        if not 0 < maximum_read_seconds <= 8 or not 1 <= len(self.targets) <= 64:
            raise ContractError('bounded_native_hardware_scope_required')
        self.maximum_read_seconds=maximum_read_seconds

    def __call__(self,target):
        started=self.clock();began=time.monotonic()
        spec=self.resolve_target(target) if self.resolve_target is not None else self.targets[target]
        def get(kind,name):
            if kind not in {'pod','node'} or not isinstance(name,str) or not re.fullmatch(r'[a-z0-9][a-z0-9.-]{0,252}',name):
                raise ContractError('native_path_hardware_name_invalid')
            remaining=self.maximum_read_seconds-(time.monotonic()-began)
            if remaining<=0:raise ContractError('native_path_hardware_deadline_exceeded')
            argv=['kubectl','--context',self.client.context,'--namespace',self.client.namespace,
                  '--request-timeout='+str(min(self.client.timeout,remaining))+'s','get',kind,name,'-o','json']
            result=self.client.runner(argv,capture_output=True,text=True,timeout=min(self.client.timeout+2,remaining),check=False)
            if result.returncode or len(result.stdout.encode())>8*1024*1024:
                raise ContractError('native_path_hardware_read_unavailable')
            return json.loads(result.stdout)
        pod=get('pod',spec['pod'])
        node_name=pod.get('spec',{}).get('nodeName')
        if (pod.get('metadata',{}).get('namespace')!=self.client.namespace or not node_name
                or spec.get('pod_uid',pod['metadata'].get('uid'))!=pod['metadata'].get('uid')
                or pod['metadata'].get('deletionTimestamp')):
            raise ContractError('native_path_hardware_pod_unavailable')
        node=get('node',node_name)
        closing_pod=get('pod',spec['pod'])
        closing_node=get('node',node_name)
        def pin(p):
            return (p.get('metadata',{}).get('uid'),p.get('metadata',{}).get('resourceVersion'),
                    p.get('metadata',{}).get('deletionTimestamp'),p.get('spec'),p.get('status',{}).get('nodeInfo'),
                    p.get('status',{}).get('capacity'))
        end=self.clock()
        if (pin(pod)!=pin(closing_pod) or pin(node)!=pin(closing_node)
                or not 0<=end-started<=self.maximum_read_seconds or time.monotonic()-began>self.maximum_read_seconds
                or node.get('metadata',{}).get('name')!=node_name or node['metadata'].get('deletionTimestamp')):
            raise ContractError('native_path_hardware_changed_or_stale')
        info=node.get('status',{}).get('nodeInfo',{})
        proof=dict(source='native-kubernetes-node-hardware/v1',target_id=target,pod_uid=pod['metadata'].get('uid'),
            node_name=node_name,node_uid=node['metadata'].get('uid'),system_uuid=info.get('systemUUID'),
            machine_id=info.get('machineID'),architecture=info.get('architecture'),operating_system=info.get('operatingSystem'),
            kernel_version=info.get('kernelVersion'),os_image=info.get('osImage'),container_runtime=info.get('containerRuntimeVersion'),
            capacity=node.get('status',{}).get('capacity'),observed_at=started,finished_at=end)
        hardware_identity(proof)
        return proof


class NativeCalibratedPathCapacityReader:
    def __init__(self,api,nf_load_reader,profiles,*,hardware_reader=None,offered_reader=None,publication_store=None,clock=time.time):
        self.api,self.nf_load_reader,self.clock=api,nf_load_reader,clock
        self.hardware_reader=hardware_reader
        self.offered_reader=offered_reader
        self.publication_store=Path(publication_store) if publication_store is not None else None
        if self.publication_store is not None:
            if not self.publication_store.is_absolute() or self.publication_store.is_symlink():
                raise ContractError('fixed_path_capacity_store_required')
            self.publication_store.parent.mkdir(parents=True,exist_ok=True)
            with open_db(self.publication_store, mode='create', fenced=False) as db, db:
                execute_statement(db, sql_records.Query.CAPACITY_380)
        self.profiles=tuple(PathCalibration(**p) for p in profiles)
        if (not self.profiles and self.publication_store is None) or len(self.profiles)>64:
            raise ContractError('bounded_native_path_calibration_required')
        # Validate pinned evidence on construction; time and hash are checked again on use.
        for profile in self.profiles:profile.load(clock())

    @staticmethod
    def _catalogue(db):
        rows=list(execute_statement(db, sql_records.Query.CAPACITY_389))
        if len(rows)>64:raise ContractError('path_capacity_current_store_unbounded')
        return rows

    @staticmethod
    def _revision(rows):
        return spaced_json_digest(rows, allow_nan=True)

    def registry_revision(self):
        if self.publication_store is None:raise ContractError('path_capacity_publication_not_configured')
        with open_db(self.publication_store, mode='create', fenced=False) as db, db:return self._revision(self._catalogue(db))

    def _current_profiles(self):
        profiles={p.profile_id:p for p in self.profiles}
        if self.publication_store is not None:
            with open_db(self.publication_store, mode='create', fenced=False) as db, db:rows=self._catalogue(db)
            for key,value in rows:
                profile=PathCalibration(**json.loads(value))
                if self.clock()>=profile.valid_until:continue
                evidence,_=profile.load(self.clock())
                if key!=evidence['target_id']:raise ContractError('path_capacity_current_identity_changed')
                profiles[profile.profile_id]=profile
        if len(profiles)>64:raise ContractError('path_capacity_current_store_unbounded')
        return tuple(profiles[k] for k in sorted(profiles))

    def publish_calibration(self,profile,sessions,*,expected_registry_revision):
        """Trusted local operator port. No public/model upload and no native write.

        Native reads complete before the short current-row CAS. Publication does
        not extend the original receipt or grant authority to a future cohort.
        Every normal capacity read repeats the current native evidence checks.
        """
        return self._publish_calibration(profile,sessions,expected_registry_revision=expected_registry_revision,
            nf_observations=None)

    def _publish_calibration(self,profile,sessions,*,expected_registry_revision,nf_observations):
        if type(profile) is not PathCalibration or self.publication_store is None:
            raise ContractError('typed_path_capacity_publication_required')
        evidence,_=profile.load(self.clock())
        if evidence['schema'] not in {'cityverse.path-calibration/v2','cityverse.path-calibration/v3','cityverse.path-calibration/v4'}:
            raise ContractError('path_capacity_historical_profile_not_authority')
        encoded=json.dumps(vars(profile),sort_keys=True)
        target=evidence['target_id']
        with open_db(self.publication_store, mode='create', fenced=False) as db, db:
            opening=self._catalogue(db)
        if self._revision(opening)!=expected_registry_revision:
            if dict(opening).get(target)==encoded:return self._revision(opening)
            raise ContractError('path_capacity_publication_revision_changed')
        diagnostic = {}
        proofs=self._capacities(tuple(sessions),(profile,),_diagnostics=diagnostic,
            _nf_observations=nf_observations)
        if set(proofs)!=set(evidence['load_shape']['session_keys']):
            import logging
            logging.getLogger('backend.onprem.intents.planning.capacity').warning('path_capacity_publication_refused reasons=%s',
                sorted({reason for item in diagnostic.get('profiles',[]) for reason in item['first_rejection'].values()}))
            if callable(getattr(self, 'failure_sink', None)):
                try:
                    self.failure_sink({'schema':'cityverse.private-path-publication-failure/v1',
                        'profile':vars(profile),'original_evidence':evidence,'evaluation':diagnostic})
                except Exception:
                    import logging
                    logging.getLogger('backend.onprem.intents.planning.capacity').warning('Private path publication failure capture unavailable')
            raise ContractError('path_capacity_publication_current_proof_missing')
        with open_db(self.publication_store, mode='create', fenced=False, timeout=5) as db, db:
            execute_statement(db, sql_records.Query.CAPACITY_445)
            rows=self._catalogue(db)
            if self._revision(rows)!=expected_registry_revision:
                # Exact response-lost replay is read-only and never refreshes expiry.
                if dict(rows).get(target)==encoded:
                    return self._revision(rows)
                raise ContractError('path_capacity_publication_revision_changed')
            now=self.clock()  # After last lock/SQL read, before the sole current write.
            if (now>=profile.valid_until or any(not is_fresh(stamp, now, NO_SKEW_WINDOW)
                    for p in proofs.values() for stamp in p['original_source_clocks'])):
                raise ContractError('path_capacity_publication_proof_expired')
            old=dict(rows).get(target)
            if old and old!=encoded and json.loads(old)['evidence_sha256']==profile.evidence_sha256:
                raise ContractError('path_capacity_original_receipt_authority_changed')
            if target not in dict(rows) and len(rows)>=64:
                raise ContractError('path_capacity_current_store_unbounded')
            execute_statement(db, sql_records.Query.CAPACITY_461,(target,encoded))
            return self._revision(self._catalogue(db))

    def current_capacities(self,sessions,*,nf_observations=None):
        profiles=self._current_profiles()
        sink=getattr(self,'failure_sink',None)
        diagnostic={'phase':'current_capacity_read'}
        receipts={} if callable(sink) else None
        result=self._capacities(sessions,profiles,_diagnostics=diagnostic,
            _nf_observations=nf_observations,_profile_receipts=receipts)
        unavailable={s.key.token for s in sessions}-set(result)
        if unavailable:
            import logging
            logging.getLogger('backend.onprem.intents.planning.capacity').warning('path_capacity_current_refused reasons=%s',
                sorted({reason for item in diagnostic.get('profiles',[])
                    for key,reason in item['first_rejection'].items() if key in unavailable})
                or ['no_current_calibration'])
        if receipts is not None:
            selected={s.key.token for s in sessions}
            for profile,evidence in receipts.values():
                expected=selected & set(evidence.get('load_shape',{}).get('session_keys',()))
                if expected and not expected<=set(result):
                    try:
                        sink({'schema':'cityverse.private-path-publication-failure/v1',
                            'profile':profile,'original_evidence':evidence,'evaluation':diagnostic})
                    except Exception:
                        import logging
                        logging.getLogger('backend.onprem.intents.planning.capacity').warning('Private current capacity failure capture unavailable')
        return result

    def _capacities(self,sessions,profiles,*,_diagnostics=None,_nf_observations=None,_profile_receipts=None):
        if not profiles:return {}
        inventory=self.api.active_inventory();now=self.clock()
        if _diagnostics is not None:
            from dataclasses import asdict
            _diagnostics.update(inventory=deepcopy(inventory),inventory_evaluated_at=now,
                sessions=[asdict(session) for session in sessions],profiles=[])
        at=inventory.get('observed_at')
        if (inventory.get('source')!='native-smf-active-sessions' or inventory.get('complete') is not True
            or not inventory.get('smf_boot_epoch') or type(inventory.get('census_revision')) is not int
            or type(at) not in (int,float) or not math.isfinite(at) or not is_fresh(at, now, NO_SKEW_WINDOW)):
            raise ContractError('native_path_current_census_missing')
        known={s.key.token:s for s in sessions};native=inventory['sessions'];result={}
        if len(known) != len(sessions):raise ContractError('native_path_known_session_duplicate')
        if len(native)>4096:raise ContractError('native_path_current_census_unbounded')
        for row in native:
            native_identity(row, inventory)
        for profile in profiles:
            evidence,capacity=profile.load(now);target=evidence['target_id']
            if _profile_receipts is not None:_profile_receipts[profile.profile_id]=(deepcopy(vars(profile)),deepcopy(evidence))
            trace = {'profile_id':profile.profile_id,'profile_loaded_at':now,
                'first_rejection':{key:'not_reached' for key in evidence.get('load_shape',{}).get('session_keys',())}}
            if _diagnostics is not None:_diagnostics['profiles'].append(trace)
            def reject(reason, keys=None):
                if _diagnostics is not None:
                    for key in (trace['first_rejection'] if keys is None else keys):
                        if trace['first_rejection'].get(key) == 'not_reached':trace['first_rejection'][key]=reason
            # v1 remains readable evidence, never newly hardware-authorized capacity.
            if (evidence['schema'] not in {'cityverse.path-calibration/v2','cityverse.path-calibration/v3','cityverse.path-calibration/v4'} or not callable(self.hardware_reader)
                    or not callable(self.offered_reader)):
                reject('reader_or_schema_unavailable');continue
            # The lower bound was measured with ALL concurrent sender paths.
            # Retain legitimate QER owner/cap/version changes; immutable native
            # PDU/PFCP/UPF incarnation changes require a new measurement instead.
            bindings=evidence['all_job_bindings']
            try:
                if calibration_cohort(inventory,bindings)!=calibration_cohort(evidence['native_census_before'],bindings):
                    reject('native_cohort_changed');continue
                envelope_clocks=current_envelope_clocks(inventory,bindings)
            except ContractError:
                reject('native_envelope_invalid');continue
            with ThreadPoolExecutor(max_workers=1) as workers:
                source=workers.submit(copy_context().run,self.offered_reader,sessions)
                hardware=self.hardware_reader(target)
                offered=source.result()
            now=self.clock()
            if _diagnostics is not None:trace.update(hardware=deepcopy(hardware),offered=deepcopy(offered),envelope_evaluated_at=now)
            if (hardware_identity(hardware)!=hardware_identity(evidence['hardware_proofs'][0])
                    or not age_fresh(now-hardware['observed_at'], NO_SKEW_WINDOW) or not is_fresh(at, now, NO_SKEW_WINDOW)):
                reject('hardware_identity_or_envelope_clock');continue
            shape=evidence['load_shape'];rates=offered.get('rates_bps',{});directions=evidence_directions(evidence)
            if (offered.get('source')!='native-current-sender-load/v1' or not is_fresh(offered.get('observed_at',float('-inf')), now, NO_SKEW_WINDOW)
                    or sum(len(r) for r in rates.values())!=shape['all_jobs_count']
                    or set(rates)!=set(shape['all_rates_kbps'])
                    or any(set(r)!=set(directions[k]) or any(type(v) not in (int,float) or not math.isfinite(v) or v<=0 for v in r.values()) for k,r in rates.items())
                    or sum(v for r in rates.values() for v in r.values())>shape['combined_budget_kbps']*1000
                    or any(rates[k][d]>shape['all_rates_kbps'][k][d]*1020 for k in rates for d in directions[k])
                    or any(k not in rates or set(rates[k])!=set(directions[k]) or any(type(v) not in (int,float)
                        or not math.isfinite(v) or not 0<v<=shape['rates_kbps'][k][d]*1020 for d,v in rates[k].items())
                        for k in shape['session_keys'])):
                reject('current_sender_shape_rate_or_clock');continue
            if inventory['smf_boot_epoch'] != evidence['native_census_before']['smf_boot_epoch']:
                reject('smf_epoch_changed');continue
            cohort=[r for r in native if r.get('upf_node_ip')==evidence['native_node_ip']]
            if not cohort:
                reject('target_cohort_missing');continue
            if {r.get('session_key') for r in cohort}!=set(evidence['load_shape']['session_keys']):
                reject('target_cohort_coverage_changed');continue
            if (len({r['session_key'] for r in cohort})!=len(cohort)
                or any(r['session_key'] not in known or r.get('upfEpoch')!=evidence['upf_epoch']
                       for r in cohort)):
                reject('target_cohort_identity_or_epoch_changed');continue
            if any(known[r['session_key']].dnn != r.get('dnn')
                   or known[r['session_key']].s_nssai != native_snssai(r)
                   or known[r['session_key']].upf_id != target for r in cohort):
                reject('known_session_target_dnn_or_slice_changed');continue
            if _nf_observations is None:
                with self.nf_load_reader.lock:
                    scope=deepcopy(self.nf_load_reader.previous.get(target))
            else:
                scope=deepcopy(_nf_observations.get(target))
            if not scope:
                reject('nf_scope_missing');continue
            # The live sampler may advance while we wait for its lock. Judge
            # the copied sample against a clock taken after acquisition.
            now=self.clock()
            if _diagnostics is not None:
                trace.update(nf_scope=deepcopy(scope),nf_evaluated_at=now)
            if scope.get('status')!='measured':
                reject('nf_scope_not_measured');continue
            if not age_fresh(now-scope['observed_at'], NO_SKEW_WINDOW):
                reject('nf_scope_stale_or_future');continue
            if nf_fingerprint(scope)!=evidence['nf_fingerprint']:
                reject('nf_scope_fingerprint_changed');continue
            if (type(scope.get('ingress_wire_bps')) not in (int,float)
                    or not 0<=scope['ingress_wire_bps']<=evidence['calibrated_wire_load_bps']):
                reject('nf_scope_outside_measured_wire_envelope');continue
            upfs=[u for u in inventory.get('upfs',()) if u.get('node_ip')==evidence['native_node_ip']]
            if (len(upfs)!=1 or upfs[0].get('upf_epoch')!=evidence['upf_epoch']
                or upfs[0].get('upf_id')!=evidence['native_upf_id']
                or not age_fresh(now-upfs[0].get('observed_at',float('-inf')), NO_SKEW_WINDOW)):
                reject('current_upf_identity_epoch_or_clock');continue
            for row in cohort:
                session=known[row['session_key']]
                if (session.upf_id!=target or session.dnn!=evidence['dnn']
                    or session.s_nssai!=evidence['s_nssai']
                    or row.get('smContextRef')!=session.key.established_epoch
                    or row.get('upf_id')!=upfs[0]['upf_id']):
                    reject('session_native_binding_changed',[row['session_key']]);continue
                if session.key.token in result:
                    raise ContractError('ambiguous_native_path_calibration')
                # Conservative equal capacity budget for every actual NF user.
                # This is explicitly a model share, not a new receiver observation.
                proof={'source':'commissioned-path-capacity','verified':True,
                    'session_key':session.key.token,'path_revision':session.path_revision,
                    'observed_at':min(*envelope_clocks,scope['observed_at'],hardware['observed_at'],offered['observed_at']),
                    'original_source_clocks':tuple([*envelope_clocks,scope['observed_at'],hardware['observed_at'],offered['observed_at']]),
                    **{d+'_capacity_bps':value for d,value in evidence['per_session_capacity_bps'][session.key.token].items()},
                    'calibration_profile_id':profile.profile_id,'calibrated_at':evidence['calibrated_at'],
                    'calibration_valid_until':profile.valid_until,
                    'calibration_evidence_sha256':profile.evidence_sha256,'native_cohort_size':len(cohort),
                    'calibration_receiver_windows':deepcopy(evidence['receiver_windows']),
                    'common_duplex_window':deepcopy(evidence['common_duplex_window']),
                    'hardware_identity':hardware_identity(hardware),
                    'capacity_definition':'conservative achieved receiver lower-bound for exact measured cohort and load shape; not maximum capacity'}
                if evidence['common_duplex_window'] is not None:
                    proof['capacity_bps']=proof['ul_capacity_bps']+proof['dl_capacity_bps']
                result[session.key.token]=proof
                if _diagnostics is not None:trace['first_rejection'][session.key.token]='verified'
        decision=self.clock()
        if _diagnostics is not None:
            _diagnostics['decision_at']=decision
            for trace in _diagnostics['profiles']:
                for key,reason in trace['first_rejection'].items():
                    if reason=='verified' and (any(not is_fresh(stamp, decision, NO_SKEW_WINDOW) for stamp in result[key]['original_source_clocks'])
                            or any(decision>=p.valid_until for p in profiles)):
                        trace['first_rejection'][key]='proof_expired_at_decision'
        return {key:proof for key,proof in result.items()
                if all(is_fresh(stamp, decision, NO_SKEW_WINDOW) for stamp in proof['original_source_clocks'])
                and all(decision<p.valid_until for p in profiles)}
