"""Match observed devices and session bindings to the intent cohort."""
from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS, seconds
from backend.onprem.domain.intents.contracts import compact_json_digest
import math
import time
import re
from copy import deepcopy
from backend.onprem.core.errors import ContractError, ActuationBlocked
from backend.onprem.domain.intents.contracts import configured_profile
from backend.onprem.domain.evidence.sessions import V2, IDENTITY_FIELDS, session_rows
from backend.onprem.domain.intents.device_contracts import DeviceAllocation
from backend.onprem.domain.evidence.ue import NATIVE_DEVICE_SOURCES, verified_device_state


class NativeDeviceClassificationReader:
    def __init__(self, *, status_reader, generation_reader, legacy_reader=None,
                 catalogue=(), maximum_age_seconds=EVIDENCE_MAX_AGE_SECONDS, clock=time.time):
        if not callable(status_reader) or not callable(generation_reader):
            raise ContractError('native_device_classification_readers_required')
        self.status_reader, self.generation_reader = status_reader, generation_reader
        self.legacy_reader = legacy_reader
        self.catalogue = tuple(catalogue)
        self.maximum_age, self.clock = maximum_age_seconds, clock

    def current_classifications(self, raw, native_rows):
        if raw.get('schemaVersion') != V2:
            if self.legacy_reader is not None:
                return self.legacy_reader.current_classifications(raw, native_rows)
            result = {}
            for owner in session_rows(raw):
                matches = [r for r in self.catalogue if r.get('supi') == owner.get('supi')
                           and str(r.get('pdu_session_id')) == str(owner.get('sessionId'))
                           and r.get('native_generation') == raw.get('generation')]
                if len(matches) != 1:
                    raise ContractError('native_ue_classification_not_verified')
                result[(owner['supi'], str(owner['sessionId']))] = matches[0]
            return result
        stage='device_generation'
        try:
            before = deepcopy(self.generation_reader())
            if before['generation'] != raw['generation']:
                raise ValueError('Generation changed')
            stage='device_status'
            actual = self.status_reader()
            if actual.get('source') not in NATIVE_DEVICE_SOURCES or actual.get('errors'):
                raise ValueError('Trusted device observer required')
            stage='device_verify'
            verified_device_state(before, actual, now=self.clock(), maximum_age=self.maximum_age)
            stage='device_cohort'
            actual_rows = {r['sessionKey']: r for r in session_rows(actual)}
            owners = session_rows(raw)
            from backend.onprem.domain.intents.scope import classification_cohort
            actual_rows=classification_cohort(raw,before,actual_rows,owners)
            allocation = {r['device']['device_id']: DeviceAllocation.from_dict(r['device'])
                          for r in before['allocation']}
            digest = compact_json_digest(before['allocation'], allow_nan=True)
            result = {}
            stage='device_identity'
            for owner in owners:
                row = actual_rows[owner['sessionKey']]
                if any(owner.get(k) != row.get(k) for k in IDENTITY_FIELDS):
                    raise ValueError('Current native incarnation changed')
                device = allocation[row['deviceId']]
                specs = [s for s in device.sessions if s.session_id == row.get('logicalSessionId')]
                if len(specs) != 1:
                    raise ValueError('Logical session not commissioned')
                spec = specs[0]
                native = native_rows[(row['supi'], str(row['pduSessionId']))]
                proof = row['proof']
                created = native.get('created_at')
                if (native.get('session_key') != row['sessionKey']
                        or native.get('supi') != row['supi']
                        or type(native.get('sessionId')) is not int or native['sessionId'] != row['pduSessionId']
                        or native.get('smContextRef') != row['establishedEpoch']
                        or native.get('establishedEpoch') != row['establishedEpoch']
                        or native.get('networkScope') != device.network_scope
                        or native.get('upf_id') != row['nativeUpfId']
                        or native.get('upfEpoch') != row['upfEpoch']
                        or not isinstance(proof.get('smfBootEpoch'), str)
                        or proof['smfBootEpoch'].lower() in {'unknown', 'none', 'null', ''}
                        or proof['smfBootEpoch'] != native.get('smf_boot_epoch')
                        or (native.get('dnn'), f"{native['sst']}-{native['sd']}") != (spec.dnn, spec.snssai)
                        or (row['dnn'], row['snssai']) != (spec.dnn, spec.snssai)
                        or type(created) not in (int, float) or not math.isfinite(created)
                        or not before['created'] <= created <= self.clock()
                        or not 0 <= self.clock() - seconds(proof['observedAt']) <= self.maximum_age):
                    raise ValueError('Native session proof differs')
                result[(row['supi'], str(row['pduSessionId']))] = dict(
                    source='ue-configuration',
                    configuration_id=f"{row['podUid']}:{row['containerId']}:{row['processEpoch']}:{digest}:{spec.session_id}",
                    supi=row['supi'], pdu_session_id=row['pduSessionId'], native_generation=raw['generation'],
                    s_nssai=spec.snssai, dnn=spec.dnn, region=spec.region, service_type=spec.service_type,
                    service_profile_id=configured_profile(spec.session_id, spec.service_type, row['slice']))
            stage='device_profile'
            if isinstance(raw.get('allocation'),dict) and 'baselineUes' in raw['allocation']:
                from backend.onprem.domain.intents.contracts import bound_city_session_profiles
                profiles=bound_city_session_profiles(raw['allocation'],[
                    dict(identity=r['sessionKey'],ue_id=r['supi'],slice=r['slice'],service_type=result[(r['supi'],str(r['pduSessionId']))]['service_type'],
                        logical_session_id=r.get('logicalSessionId',''),access_slice=allocation[r['deviceId']].access_slice)
                    for r in owners],**({'fixed_population':raw['fixedPopulation']} if 'fixedPopulation' in raw else {}))
                for row in owners:
                    result[(row['supi'],str(row['pduSessionId']))]['service_profile_id']=profiles[row['sessionKey']]
            stage='device_spatial'
            from backend.onprem.domain.intents.scope import verified_spatial_regions
            spatial=verified_spatial_regions(raw,before,actual,now=self.clock(),maximum_age=self.maximum_age)
            for row in owners:
                result[(row['supi'],str(row['pduSessionId']))]['spatial_regions']=spatial.get(row['sessionKey'],())
            stage='device_generation_close'
            after = self.generation_reader()
            if any(after.get(k) != before.get(k) for k in ('generation', 'created', 'allocation')):
                raise ValueError('Generation changed during classification')
            return result
        except Exception as error:
            from backend.onprem.domain.intents.effect_evidence import capture_native_failure
            capture_native_failure(getattr(self,'failure_sink',None),stage,error)
            raise ContractError('native_device_classification_not_verified') from None


class NativeKubernetesObserver:
    """Fixed argv and exact Pod generation; never infer services from a city subset."""

    def __init__(self, client, *, pod_allowlist, service_inventory_reader=None,
                 maximum_age_seconds=EVIDENCE_MAX_AGE_SECONDS, clock=time.time):
        self.client = client
        self.pods = frozenset(pod_allowlist)
        self.service_inventory_reader = service_inventory_reader
        self.maximum_age = maximum_age_seconds
        self.clock = clock

    def _pod(self, pod, container=None):
        if pod not in self.pods or not re.fullmatch(r"[a-z0-9][a-z0-9.-]{0,252}", pod):
            raise ActuationBlocked("Pod is outside native observer scope")
        value = self.client.call("get", "pod", pod, "-o", "json")
        if value.get("metadata", {}).get("name") != pod or not value["metadata"].get("uid"):
            raise ActuationBlocked("Exact Pod identity is unavailable")
        if container is None:
            return value, None
        if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{0,252}", container):
            raise ActuationBlocked("Exact container name is required")
        rows = [s for s in value.get("status", {}).get("containerStatuses", ())
                if s.get("name") == container]
        if len(rows) != 1 or rows[0].get("ready") is not True or "running" not in rows[0].get("state", {}):
            raise ActuationBlocked("Exact running container is unavailable")
        return value, rows[0]

    def memory(self, pod, container):
        started = self.clock()
        before, old = self._pod(pod, container)
        argv = ["kubectl", "--context", self.client.context, "--namespace", self.client.namespace,
                f"--request-timeout={self.client.timeout}s", "exec", pod, "-c", container, "--", "cat"]
        result = None
        for paths in (("/sys/fs/cgroup/memory.current", "/sys/fs/cgroup/memory.stat"),
                      ("/sys/fs/cgroup/memory/memory.usage_in_bytes", "/sys/fs/cgroup/memory/memory.stat")):
            try:
                result = self.client.runner([*argv, *paths], capture_output=True, text=True,
                                           timeout=self.client.timeout + 2, check=False)
            except Exception:
                continue
            if result.returncode == 0:
                break
        if result is None or result.returncode or len(result.stdout.encode()) > 16384:
            raise ActuationBlocked("Native cgroup memory is unavailable")
        try:
            lines = result.stdout.splitlines()
            usage = int(lines[0])
            counters = {}
            for line in lines[1:]:
                key, raw = line.split()
                if key in counters:
                    raise ValueError("Duplicate memory counter")
                counters[key] = int(raw)
            if usage < 0 or any(value < 0 for value in counters.values()):
                raise ValueError("Negative memory counter")
            inactive = counters.get("total_inactive_file", counters.get("inactive_file"))
            if inactive is None or inactive > usage:
                raise ValueError("Working set counter is unavailable")
        except (ValueError, IndexError):
            raise ActuationBlocked("Native cgroup memory is invalid") from None
        observed = self.clock()
        after, current = self._pod(pod, container)
        if (after["metadata"]["uid"] != before["metadata"]["uid"]
                or current.get("restartCount") != old.get("restartCount")
                or not 0 <= self.clock() - started <= self.maximum_age):
            raise ActuationBlocked("Container generation changed during memory observation")
        return {"fresh": True, "uid": after["metadata"]["uid"], "container": container,
                "restart_count": current.get("restartCount", 0),
                "working_set_bytes": usage - inactive, "usage_bytes": usage,
                "observed_at": observed, "source": "native-container-cgroup"}

    def services(self, pod):
        if self.service_inventory_reader is None:
            raise ActuationBlocked("Complete native NF service inventory is not configured")
        before, _ = self._pod(pod)
        proof = self.service_inventory_reader(pod)
        at = proof.get("observed_at")
        if (proof.get("source") != "native-smf-active-sessions" or proof.get("complete") is not True
                or proof.get("pod_uid") != before["metadata"]["uid"]
                or not proof.get("smf_boot_epoch") or not proof.get("upf_epoch")
                or type(at) not in (int, float) or not math.isfinite(at)
                or not 0 <= self.clock() - at <= self.maximum_age
                or not isinstance(proof.get("sessions"), list)):
            raise ActuationBlocked("Fresh complete native service inventory is required")
        seen, services = set(), set()
        for row in proof["sessions"]:
            key = row.get("session_key")
            ids = row.get("service_ids")
            if (not isinstance(key, str) or not key or key in seen
                    or not isinstance(ids, list) or not ids
                    or any(not isinstance(v, str) or not v for v in ids)):
                raise ActuationBlocked("Native service classification is incomplete")
            seen.add(key)
            services.update(ids)
        after, _ = self._pod(pod)
        if after["metadata"]["uid"] != before["metadata"]["uid"]:
            raise ActuationBlocked("NF identity changed during service inventory")
        return tuple(sorted(services))

from backend.onprem.domain.intents.contracts import SessionKey
from backend.onprem.domain.intents.contracts import matches_service_types
from backend.onprem.domain.evidence.intent_observations import authority_projection
from backend.onprem.runtime.sources.observation_scope import checkpoint, read_consistently


class NativeBindingBatch(dict):
    def __init__(self, proofs, target_session_keys, census_revision,registry_revision=None):
        super().__init__(proofs)
        self.census_revision = census_revision
        self.registry_revision=registry_revision
        self.target_session_keys = tuple((target, tuple(sorted(keys)))
                                        for target, keys in sorted(target_session_keys.items()))


class NativeSessionBindingReader:
    """One native census per city snapshot, without historical reports or SUPI-only joins."""

    def __init__(self, api, *, network_scope, smf_id, upf_bindings, catalogue=(),
                 classification_reader=None, maximum_age_seconds=EVIDENCE_MAX_AGE_SECONDS, clock=time.time,current_upfs=None):
        self.api, self.scope, self.smf_id = api, network_scope, smf_id
        self.upfs = dict(upf_bindings)
        self.catalogue = tuple(catalogue)
        self.classification_reader = classification_reader
        self.maximum_age, self.clock = maximum_age_seconds, clock
        self.current_upfs=current_upfs
        if not network_scope or not smf_id or len(self.catalogue) > 10000 or not self.upfs or len(self.upfs) > 64:
            raise ContractError('invalid_native_session_inventory_configuration')
        addresses = [row.get('native_node_ip') for row in self.upfs.values()]
        if any(not address for address in addresses) or len(set(addresses)) != len(addresses):
            raise ContractError('ambiguous_commissioned_native_upf_identity')

    def _classification(self, owner, raw, native):
        if self.classification_reader is not None:
            row = self.classification_reader(owner, raw, native)
        else:
            rows = [r for r in self.catalogue if r.get('supi') == owner.get('supi')
                    and str(r.get('pdu_session_id')) == str(owner.get('sessionId'))
                    and r.get('native_generation') == raw.get('generation')]
            if len(rows) != 1:
                raise ContractError('native_session_classification_not_commissioned')
            row = rows[0]
        return self._validate_classification(row, raw, native)

    @staticmethod
    def _validate_classification(row, raw, native):
        matches_service_types((), row.get('service_type'), row.get('service_profile_id', ''))
        snssai = f"{native['sst']}-{native['sd']}"
        if (row.get('source') not in {'ue-configuration', 'ursp'} or not row.get('configuration_id')
                or row.get('supi') != native['supi']
                or str(row.get('pdu_session_id')) != str(native['sessionId'])
                or row.get('native_generation') != raw.get('generation')
                or row.get('s_nssai') != snssai or row.get('dnn') != native['dnn']
                or not row.get('region') or not row.get('service_type')):
            raise ContractError('native_session_classification_not_commissioned')
        return row

    def current_bindings(self, raw,*,upf_scope=None):
        generation_reader=getattr(self.classification_reader,'generation_reader',None)
        if upf_scope is not None or self.current_upfs is None or not callable(generation_reader):
            return self._current_bindings(raw,upf_scope=upf_scope)
        def authority():
            return dict(raw=deepcopy(raw),generation=authority_projection(generation_reader()))
        return read_consistently(lambda:self._current_bindings(raw),authority,maximum_seconds=self.maximum_age)

    def _current_bindings(self, raw,*,upf_scope=None):
        stage='registry_open'
        try:
            scope=upf_scope or (self.current_upfs.proof() if self.current_upfs is not None else None)
            upfs=scope.bindings() if scope is not None else self.upfs
            owners = session_rows(raw)
            stage='census_read'
            checkpoint()
            inventory = self.api.active_inventory()
            stage='census_validate'
            if scope is not None:scope.validate_census(inventory)
            at = inventory.get('observed_at')
            if (inventory.get('source') != 'native-smf-active-sessions'
                    or inventory.get('complete') is not True
                    or inventory.get('network_scope') != self.scope
                    or not inventory.get('smf_boot_epoch')
                    or type(inventory.get('census_revision')) is not int or inventory['census_revision'] < 0
                    or type(at) not in (int, float) or not math.isfinite(at)
                    or not 0 <= self.clock() - at <= self.maximum_age
                    or not isinstance(inventory.get('sessions'), list)
                    or len(inventory['sessions']) > 4096):
                raise ValueError('Incomplete native census')
            stage='upf_validate'
            upf_rows=inventory.get('upfs')
            if not isinstance(upf_rows,list) or not 1<=len(upf_rows)<=64:
                raise ValueError('Missing full native UPF census')
            native_upfs={};upf_ids=set()
            for upf in upf_rows:
                stamp=upf.get('observed_at')
                if (not upf.get('target_id') or not upf.get('node_ip') or not upf.get('upf_id')
                    or not upf.get('upf_epoch') or upf['node_ip'] in native_upfs or upf['upf_id'] in upf_ids
                    or type(stamp) not in (int,float) or not math.isfinite(stamp)
                    or not at<=stamp<=self.clock() or not 0<=self.clock()-stamp<=self.maximum_age):
                    raise ValueError('Ambiguous native UPF census')
                native_upfs[upf['node_ip']]=upf;upf_ids.add(upf['upf_id'])
            for commissioned in upfs.values():
                native_upf=native_upfs[commissioned['native_node_ip']]
                if commissioned.get('native_upf_id',native_upf['upf_id'])!=native_upf['upf_id']:
                    raise ValueError('Commissioned UPF changed')
            stage='session_validate'
            native_rows, refs = {}, set()
            for native in inventory['sessions']:
                key = SessionKey(self.scope, native['supi'], native['sessionId'], native['smContextRef'])
                identity = native['supi'], str(native['sessionId'])
                created = native.get('created_at')
                native_upf=native_upfs[native['upf_node_ip']]
                if (native.get('networkScope') != self.scope or native.get('session_key') != key.token
                        or native.get('establishedEpoch') != key.established_epoch
                        or identity in native_rows or key.established_epoch in refs
                        or not native.get('upf_id') or not native.get('upf_node_ip')
                        or native['upf_id']!=native_upf['upf_id'] or native.get('upfEpoch')!=native_upf['upf_epoch']
                        or native.get('smf_boot_epoch')!=inventory['smf_boot_epoch']
                        or not native.get('upfEpoch') or not str(native.get('pfcpSeid', '')).isdigit()
                        or not 0 < int(native['pfcpSeid']) < 2**64
                        or type(created) not in (int, float) or not math.isfinite(created)
                        or not 0 < created <= native_upf['observed_at']):
                    raise ValueError('Ambiguous native session generation')
                native_rows[identity] = native
                refs.add(key.established_epoch)
            cohorts = {target: [] for target in upfs}
            for native in native_rows.values():
                for target, configuration in upfs.items():
                    if configuration['native_node_ip'] == native['upf_node_ip']:
                        cohorts[target].append(native['session_key'])
            result = {}
            stage='classification'
            checkpoint()
            classification_batch = None
            if owners and hasattr(self.classification_reader, 'current_classifications'):
                classification_batch = self.classification_reader.current_classifications(raw, native_rows)
            stage='owner_binding'
            for owner in owners:
                identity = owner.get('supi'), str(owner.get('sessionId'))
                native = native_rows[identity]
                target = upfs[owner['upf']]
                if (target.get('native_node_ip') != native['upf_node_ip']
                        or target.get('native_upf_id', native['upf_id']) != native['upf_id']
                        or owner.get('upfEpoch') != native['upfEpoch']
                        or not target.get('slice_instance_id') or identity in result):
                    raise ValueError('Native UPF identity changed')
                if raw.get('schemaVersion') == V2 and (
                        owner['sessionKey'] != native['session_key']
                        or owner['smContextRef'] != native['smContextRef']
                        or owner['establishedEpoch'] != native['establishedEpoch']
                        or owner['nativeUpfId'] != native['upf_id']
                        or owner['dnn'] != native['dnn']
                        or owner['snssai'] != f"{native['sst']}-{native['sd']}"):
                    raise ValueError('Native device session identity changed')
                classification = (classification_batch[identity] if classification_batch is not None
                                  else self._classification(owner, raw, native))
                if classification_batch is not None:
                    # Batch readers provide native proofs, but the same identity
                    # and classification contract applies to every result.
                    classification = self._validate_classification(classification, raw, native)
                key = SessionKey(self.scope, native['supi'], native['sessionId'], native['smContextRef'])
                # Application isolation is not asserted by a session-level census.
                binding = dict(key=dict(network_scope=key.network_scope, supi=key.supi,
                    pdu_session_id=key.pdu_session_id, established_epoch=key.established_epoch),
                    s_nssai=f"{native['sst']}-{native['sd']}", dnn=native['dnn'], smf_id=self.smf_id,
                    upf_id=owner['upf'], slice_instance_id=target['slice_instance_id'],
                    region=classification['region'], service_type=classification['service_type'],
                    path_revision=f"{inventory['smf_boot_epoch']}:{native['upf_id']}:{native['upfEpoch']}:{native['pfcpSeid']}",
                    flows=[], service_profile_id=classification.get('service_profile_id', ''),
                    spatial_regions=(classification.get('spatial_regions',()) if type(self.classification_reader) is NativeDeviceClassificationReader else ()))
                proof_at=min(at,scope.snapshot.observed_at,*[b.observed_at for b in scope.snapshot.observation_bindings()]) if scope is not None else at
                result[identity] = dict(source='native-smf-session-inventory', observed_at=proof_at,
                    native_supi=native['supi'], native_session_id=native['sessionId'],
                    native_generation=raw['generation'], upf_epoch=native['upfEpoch'],
                    native_upf_id=native['upf_id'],
                    sm_context_ref=native['smContextRef'], smf_boot_epoch=inventory['smf_boot_epoch'],
                    session_created_at=native['created_at'], binding=binding)
            stage='registry_close'
            checkpoint()
            if scope is not None and upf_scope is None:scope.finish()
            return NativeBindingBatch(result, cohorts,
                                      (inventory['smf_boot_epoch'], inventory['census_revision']),
                                      scope.revision if scope is not None else None)
        except ContractError as error:
            from backend.onprem.domain.intents.effect_evidence import capture_native_failure
            capture_native_failure(getattr(self,'failure_sink',None),stage,error)
            raise
        except Exception as error:
            from backend.onprem.domain.intents.effect_evidence import capture_native_failure
            capture_native_failure(getattr(self,'failure_sink',None),stage,error)
            raise ContractError('native_session_inventory_binding_unavailable') from None
