"""Exact-command native city demand release and independent proof readback."""
from __future__ import annotations

from backend.onprem.core.time_codec import EVIDENCE_WINDOW, NO_SKEW_WINDOW, age_fresh
import asyncio
from copy import deepcopy
from datetime import datetime, timedelta, timezone

from backend.onprem.domain.intents.allocation_ports import NativeDemandReleaseReceipt
from backend.onprem.domain.intents.infrastructure import digest
from backend.onprem.core.time_codec import instant
from backend.onprem.domain.evidence.sessions import IDENTITY_FIELDS, V2, session_rows
from backend.onprem.domain.scenarios.lifecycle import continuous_drain_marker, read_cleanup


def _ref(label, command_id, value):
    return label + '-' + digest({'command_id': command_id, 'value': value})


class NativeCityDemandRelease:
    def __init__(self, *, repository, round_ledger, coordinator_reader,
                 command_authority_reader, policy_reader, read_only=False):
        if (repository is None or round_ledger is None or not callable(coordinator_reader)
                or not callable(command_authority_reader)
                or not callable(getattr(policy_reader, 'read', None))):
            raise ValueError('Trusted native city release readers required')
        self.repository, self.round_ledger = repository, round_ledger
        self.coordinator_reader = coordinator_reader
        self.command_authority_reader = command_authority_reader
        self.policy_reader = policy_reader
        if type(read_only) is not bool:
            raise ValueError('Explicit native release mode required')
        self.read_only = read_only

    def commissioned(self):
        coordinator = self.coordinator_reader()
        resources = getattr(coordinator, 'resources', None)
        traffic = getattr(resources, 'traffic_execution', None)
        resident = getattr(resources, 'resident_native', None)
        traffic_methods = ('readback_city_demand',) if self.read_only else (
            'stop_city_demand', 'readback_city_demand')
        resource_methods = ('readback_city_resident_release_evidence', 'policy_quiet') if self.read_only else (
            'resident_release_evidence', 'readback_city_resident_release_evidence', 'policy_quiet')
        resident_methods = ('released_plan', 'project') if self.read_only else (
            'release', 'released_plan', 'project')
        return (resources is not None and traffic is not None and resident is not None
                and all(callable(getattr(traffic, name, None)) for name in traffic_methods)
                and all(callable(getattr(resources, name, None)) for name in resource_methods)
                and callable(getattr(self.policy_reader, 'read', None))
                and all(callable(getattr(resident, name, None)) for name in resident_methods)
                and callable(getattr(self.round_ledger.authority,
                                     'outstanding_city_native_dispatch', None)))

    def _authority(self, *, command_id, operation_id, allocation_id, demand_id,
                   round_id, deadline_at):
        value = self.command_authority_reader(command_id)
        if not isinstance(value, dict) or any(value.get(key) != expected for key, expected in (
                ('native_command_id', command_id), ('operation_id', operation_id),
                ('allocation_id', allocation_id), ('demand_id', demand_id), ('round_id', round_id))):
            raise ValueError('Durable city release command lineage changed')
        if (not isinstance(deadline_at, datetime) or deadline_at.tzinfo is None
                or deadline_at.utcoffset() != timezone.utc.utcoffset(None)
                or instant(value['deadline_at']) != deadline_at):
            raise ValueError('Original UTC city release deadline changed')
        return value

    def _snapshot(self, authority):
        snapshot = read_cleanup(self.round_ledger)
        if (snapshot.get('stage') != 'cleaning'
                or snapshot.get('allocationMode') != 'continuous'
                or snapshot.get('sequence') != authority.get('expected_round_sequence')
                or any(snapshot.get(field) != authority[key] for field, key in (
                    ('roundId', 'round_id'), ('allocationId', 'allocation_id'),
                    ('demandId', 'demand_id')))
                or not isinstance(snapshot.get('fixedPopulation'), dict)
                or not snapshot['fixedPopulation'].get('owner')
                or not snapshot['fixedPopulation'].get('allocations')):
            raise ValueError('Exact cleaning city resident round required')
        marker = continuous_drain_marker(snapshot)
        if (marker is None or marker.get('commandKey') != authority.get('idempotency_key')):
            raise ValueError('Original city demand traffic drain fence changed')
        coordinator = self.coordinator_reader()
        attached = getattr(coordinator, 'scenario_attachment_reader', None)
        if not callable(attached) or attached(snapshot['roundId']) is not None:
            raise ValueError('Attached policy still owns city demand')
        return snapshot, coordinator.resources

    @staticmethod
    def _traffic_ref(snapshot, command_id, observed):
        if (not isinstance(observed, dict) or observed.get('source') != 'native-city-traffic-absence/v1'
                or observed.get('round_id') != snapshot['roundId']
                or observed.get('allocation_id') != snapshot['allocationId']
                or observed.get('demand_id') != snapshot['demandId']
                or observed.get('generation') != snapshot['generation']
                or observed.get('complete') is not True or observed.get('native_absent') is not True
                or not isinstance(observed.get('claims'), list) or not observed.get('evidence_ref')):
            raise ValueError('Native city traffic absence is incomplete')
        stable = {key: observed[key] for key in
                  ('round_id', 'allocation_id', 'demand_id', 'generation', 'claims')}
        return _ref('traffic-absence', command_id, stable), instant(observed['observed_at'])

    def _policy_ref(self, resources, snapshot, authority, retained_sessions=None):
        if resources.policy_quiet() is not True:
            raise ValueError('Durable policy inventory still owns actions')
        native = self.policy_reader.read(snapshot, authority,
                                         retained_sessions=retained_sessions)
        if (not isinstance(native, dict) or native.get('source') != 'native-city-policy-release/v1'
                or native.get('complete') is not True
                or any(native.get(key) != authority[value] for key, value in (
                    ('native_command_id', 'native_command_id'), ('operation_id', 'operation_id'),
                    ('principal_id', 'principal_id'), ('allocation_id', 'allocation_id'),
                    ('demand_id', 'demand_id'), ('round_id', 'round_id'),
                    ('expected_round_sequence', 'expected_round_sequence')))
                or native.get('request_id') != snapshot['requestId']
                or native.get('generation') != snapshot['generation']
                or any(not isinstance(native.get(key), str) or not native[key].startswith('sha256:')
                       for key in ('evidence_ref', 'lineage_ref', 'qer_ref', 'af_ref'))):
            raise ValueError('Native scoped policy restoration is incomplete')
        return native['evidence_ref'], instant(native['observed_at'])

    async def _release_only_cohort(self, resources, snapshot, authority):
        """Read the original resident roster's current PDU without publishing it."""
        from backend.onprem.runtime.policy.city_release import CityReleaseSessionCohort

        fixed = snapshot.get('fixedPopulation') or {}
        owner, allocations = fixed.get('owner'), fixed.get('allocations')
        resident = resources.resident_native
        plan = resident.released_plan(owner, snapshot['generation'])
        if (owner != snapshot.get('requestId') or not isinstance(allocations, list)
                or not allocations or not isinstance(plan, dict)
                or plan.get('owner') != owner or plan.get('generation') != snapshot['generation']
                or plan.get('phase') != 'released'):
            raise ValueError('Original released resident selection required')
        roster = {row.get('deviceId'): row for row in allocations if isinstance(row, dict)}
        def owner_fence():
            current, _ = self._snapshot(authority)
            if (current.get('sequence') != snapshot['sequence']
                    or current.get('generation') != snapshot['generation']
                    or current.get('fixedPopulation') != fixed):
                raise ValueError('Original resident release owner changed during native read')

        controller = resources.controller
        reader = getattr(controller, 'read_current_native', None)
        if not callable(reader):
            raise ValueError('Commissioned native resident V2 reader required')
        await asyncio.to_thread(owner_fence)
        async with asyncio.timeout(15):
            current = await reader(snapshot['generation'], before_native=owner_fence,
                                   before_closing=owner_fence)
        await asyncio.to_thread(owner_fence)
        if (not isinstance(current, dict) or current.get('schemaVersion') != V2
                or current.get('generation') != snapshot['generation']
                or current.get('errors')):
            raise ValueError('Complete fresh resident native V2 census required')
        observed_at = instant(current.get('observedAt'))
        if not age_fresh((datetime.now(timezone.utc)-observed_at).total_seconds(), NO_SKEW_WINDOW):
            raise ValueError('Resident native V2 source is stale or future')
        if plan.get('releaseMode') is None:
            selected_records = plan.get('records', ())
        else:
            raise ValueError('Unknown resident release mode')
        records = {row.get('device', {}).get('device_id'): row
                   for row in selected_records if isinstance(row, dict)}
        if (None in roster or len(roster) != len(allocations)
                or None in records or len(records) != len(selected_records)
                or set(records) != set(roster)
                or any(records[device_id].get('supi') != row.get('supi')
                       for device_id, row in roster.items())):
            raise ValueError('Original resident selection changed')
        # The commissioned controller verifies all native devices/sessions;
        # projection then selects exactly the original city's resident cohort.
        projected = resident.project(fixed, current)
        sessions = session_rows(projected)
        devices = projected.get('devices')
        if (not isinstance(devices, list) or len(devices) != len(roster)
                or {row.get('deviceId') for row in devices} != set(roster)
                or not sessions):
            raise ValueError('Exact retained resident native roster is incomplete')
        expected_rows = []
        for device_id, record in records.items():
            reserved = record.get('reservedSessions')
            if (not isinstance(reserved, list) or not reserved
                    or any(not isinstance(row, dict) or row.get('supi') != record['supi']
                           or type(row.get('pdu_session_id')) is not int
                           or not row.get('slice') for row in reserved)):
                raise ValueError('Original resident PDU reservation is incomplete')
            expected_rows.extend((device_id, row['supi'], row['pdu_session_id'], row['slice'])
                                 for row in reserved)
        expected = set(expected_rows)
        if len(expected) != len(expected_rows):
            raise ValueError('Original resident PDU reservation is ambiguous')
        actual = {(row['deviceId'], row['supi'], row['pduSessionId'], row['slice'])
                  for row in sessions}
        if len(actual) != len(sessions) or actual != expected:
            raise ValueError('Retained native PDU census differs from reserved sessions')
        for row in sessions:
            record = records[row['deviceId']]
            proof = row.get('proof')
            spatial = proof.get('spatialRan') if isinstance(proof, dict) else None
            if (row.get('supi') != roster[row['deviceId']].get('supi')
                    or row.get('servingCellId') != record.get('servingCellId')
                    or row.get('sourceLocation') != record.get('sourceLocation')
                    or (record.get('targetUpfId') is not None
                        and row.get('upf') != record['targetUpfId'])
                    or not row.get('pfcpSeid') or not row.get('smContextRef')
                    or not isinstance(proof, dict)
                    or proof.get('source') != 'native-free-ran-ue-single-session/v2'
                    or proof.get('sessionKey') != row['sessionKey']
                    or any(proof.get(flag) is not True for flag in
                           ('amf_registered', 'smf_active', 'pfcp_kernel_verified',
                            'tun_present', 'connectivity_verified'))
                    or not proof.get('smfBootEpoch')
                    or any(proof.get(field) != row[field] for field in
                           ('podUid', 'containerId', 'processEpoch', 'upfEpoch'))
                    or not isinstance(spatial, dict)
                    or spatial.get('pdr_far_gnb_verified') is not True
                    or spatial.get('servingCellId') != row['servingCellId']
                    or not spatial.get('gnbIncarnation')
                    or not spatial.get('amfIncarnation')
                    or not spatial.get('peer')):
                raise ValueError('Retained native PDU path or PFCP incarnation changed')
            if any(not age_fresh((datetime.now(timezone.utc)-instant(source_at)).total_seconds(), NO_SKEW_WINDOW)
                   for source_at in (proof.get('observedAt'), spatial.get('observedAt'))):
                raise ValueError('Retained native PDU source is stale or future')
        return CityReleaseSessionCohort(
            native_command_id=authority['native_command_id'],
            operation_id=authority['operation_id'], principal_id=authority['principal_id'],
            allocation_id=authority['allocation_id'], demand_id=authority['demand_id'],
            round_id=authority['round_id'], request_id=snapshot['requestId'],
            expected_round_sequence=authority['expected_round_sequence'],
            generation=snapshot['generation'], observed_at=observed_at,
            sessions=tuple(deepcopy(sessions)))

    @staticmethod
    def _same_cohort(before, after):
        if type(before) is not type(after) or before is None or after is None:
            return False
        keys = (*IDENTITY_FIELDS, 'pfcpSeid', 'servingCellId', 'sourceLocation')
        def identity(row):
            proof = deepcopy(row.get('proof'))
            if not isinstance(proof, dict):
                return None
            proof.pop('observedAt', None)
            spatial = proof.get('spatialRan')
            if not isinstance(spatial, dict):
                return None
            spatial.pop('observedAt', None)
            return {key: row.get(key) for key in keys} | {'proof': proof}
        first = {row['sessionKey']: identity(row) for row in before.sessions}
        second = {row['sessionKey']: identity(row) for row in after.sessions}
        return len(first) == len(before.sessions) and len(second) == len(after.sessions) and first == second

    @staticmethod
    def _resident_ref(resources, snapshot, evidence, command_id):
        owner = snapshot['fixedPopulation']['owner']
        plan = resources.resident_native.released_plan(owner, snapshot['generation'])
        devices = {row['deviceId'] for row in snapshot['fixedPopulation']['allocations']}
        if (not isinstance(plan, dict) or plan.get('phase') != 'released'
                or plan.get('owner') != owner or plan.get('generation') != snapshot['generation']
                or len(devices) != len(snapshot['fixedPopulation']['allocations'])):
            raise ValueError('Resident selection lease was not durably released')
        if plan.get('releaseMode') is None:
            records, abort_ref = plan.get('records', []), None
        else:
            raise ValueError('Unknown resident release mode')
        if len(records) != len(devices) or {row.get('device', {}).get('device_id') for row in records} != devices:
            raise ValueError('Resident effective selection changed')
        stable = dict(owner=owner, round_id=snapshot['roundId'], generation=snapshot['generation'],
                      devices=sorted(devices), native_epochs=list(evidence.native_epochs),
                      release_mode=plan.get('releaseMode'), abort_ref=abort_ref)
        return (_ref('resident-release', command_id, stable),
                datetime.fromtimestamp(evidence.observed_at, timezone.utc))

    async def _read(self, authority, *, initial):
        command_id, deadline = authority['native_command_id'], instant(authority['deadline_at'])
        if initial and datetime.now(timezone.utc) >= deadline:
            raise ValueError('Original city release deadline expired before native dispatch')
        snapshot, resources = await asyncio.to_thread(self._snapshot, authority)
        traffic = resources.traffic_execution
        if initial:
            if datetime.now(timezone.utc) >= deadline:
                raise ValueError('Original city release deadline expired before traffic stop')
            traffic_evidence = await traffic.stop_city_demand(
                snapshot['roundId'], snapshot['demandId'], deadline_at=deadline)
            latest, _ = await asyncio.to_thread(self._snapshot, authority)
            if (latest.get('sequence'), latest.get('generation')) != (snapshot.get('sequence'), snapshot.get('generation')):
                raise ValueError('City release owner changed after traffic stop')
            if datetime.now(timezone.utc) >= deadline:
                raise ValueError('Original city release deadline expired before resident write')
            resident_evidence = await resources.resident_release_evidence(snapshot)
            def owner_guard():
                latest, _ = self._snapshot(authority)
                if (latest.get('generation') != snapshot.get('generation')
                        or latest.get('sequence') != snapshot.get('sequence')
                        or latest.get('fixedPopulation') != snapshot.get('fixedPopulation')
                        or datetime.now(timezone.utc) >= deadline):
                    raise ValueError('Resident release owner changed')
            await resources.resident_native.release(snapshot['fixedPopulation']['owner'],
                snapshot['fixedPopulation'], snapshot, evidence=resident_evidence,
                ownership_guard=owner_guard)
        else:
            read_deadline = datetime.now(timezone.utc) + timedelta(seconds=15)
            traffic_evidence = await traffic.readback_city_demand(
                snapshot['roundId'], snapshot['demandId'], deadline_at=read_deadline)
            resident_evidence = await resources.readback_city_resident_release_evidence(snapshot)
        traffic_ref, traffic_at = self._traffic_ref(snapshot, command_id, traffic_evidence)
        if snapshot.get('perSession') not in (None, []) and not isinstance(snapshot.get('perSession'), list):
            raise ValueError('Malformed original retained session cohort')
        if snapshot.get('perSession'):
            policy_ref, policy_at = await asyncio.to_thread(
                self._policy_ref, resources, snapshot, authority)
        else:
            cohort = await self._release_only_cohort(resources, snapshot, authority)
            policy_ref, policy_at = await asyncio.to_thread(
                self._policy_ref, resources, snapshot, authority, cohort)
            closing_cohort = await self._release_only_cohort(resources, snapshot, authority)
            if not self._same_cohort(cohort, closing_cohort):
                raise ValueError('Resident native session incarnation changed during policy proof')
        admission_ref, admission_at = await asyncio.to_thread(
            self._resident_ref, resources, snapshot, resident_evidence, command_id)
        pending = await asyncio.to_thread(
            self.round_ledger.authority.outstanding_city_native_dispatch, snapshot['roundId'])
        if pending:
            raise ValueError('City native writer remains in flight')
        observed_at = min(traffic_at, policy_at, admission_at)
        closing, _ = await asyncio.to_thread(self._snapshot, authority)
        if (closing.get('sequence'), closing.get('generation')) != (snapshot.get('sequence'), snapshot.get('generation')):
            raise ValueError('City release owner changed during native proof')
        now = datetime.now(timezone.utc)
        if ((initial and (now > deadline or observed_at > deadline))
                or any(not age_fresh((now - source_at).total_seconds(), EVIDENCE_WINDOW)
                       for source_at in (traffic_at, policy_at, admission_at))):
            raise ValueError('Native city release proof expired')
        return NativeDemandReleaseReceipt(
            command_id=command_id, operation_id=authority['operation_id'],
            allocation_id=authority['allocation_id'], demand_id=authority['demand_id'],
            round_id=authority['round_id'],
            evidence_ref=_ref('city-native-release', command_id,
                (traffic_ref, policy_ref, admission_ref)),
            traffic_stop_ref=traffic_ref, policy_release_ref=policy_ref,
            admission_release_ref=admission_ref, observed_at=observed_at)

    async def release(self, *, command_id, operation_id, allocation_id, demand_id,
                      round_id, deadline_at):
        if self.read_only:
            raise ValueError('Offline native release port forbids every dispatch')
        authority = self._authority(command_id=command_id, operation_id=operation_id,
            allocation_id=allocation_id, demand_id=demand_id, round_id=round_id,
            deadline_at=deadline_at)
        if not self.commissioned():
            return None
        try:
            return await self._read(authority, initial=True)
        except Exception as error:
            # Stop/admission writes may have taken effect before a later source
            # failed.  Keep the original child in recovery, never redispatch.
            from backend.onprem.intents.application.allocation_release import NativeReleaseUnknown
            raise NativeReleaseUnknown('Exact native city release outcome unknown') from error

    async def readback(self, *, command_id, operation_id, allocation_id, demand_id,
                       round_id, deadline_at):
        authority = self._authority(command_id=command_id, operation_id=operation_id,
            allocation_id=allocation_id, demand_id=demand_id, round_id=round_id,
            deadline_at=deadline_at)
        if not self.commissioned():
            return None
        try:
            return await self._read(authority, initial=False)
        except Exception:
            return None


class NativeCityReleaseVerifier:
    def __init__(self, *, repository, round_ledger, coordinator_reader,
                 command_authority_reader, release_port):
        if (repository is None or round_ledger is None or not callable(coordinator_reader)
                or not callable(command_authority_reader) or release_port is None):
            raise ValueError('Trusted native city release verifier readers required')
        self.repository, self.release_port = repository, release_port

    def commissioned(self):
        return (self.release_port.commissioned() is True
                and callable(getattr(self.repository, 'release_authority_for_round', None)))

    async def verify(self, proof, *, command_id):
        from backend.onprem.domain.intents.allocations import DemandReleaseProof
        if type(proof) is not DemandReleaseProof or not self.commissioned():
            return False
        try:
            authority = await asyncio.to_thread(self.repository.release_authority_for_round,
                                                command_id)
            if authority['round_command_id'] != command_id or proof.lease_release_ref != command_id:
                return False
            receipt = await self.release_port.readback(
                command_id=authority['native_command_id'], operation_id=authority['operation_id'],
                allocation_id=authority['allocation_id'], demand_id=authority['demand_id'],
                round_id=authority['round_id'], deadline_at=instant(authority['deadline_at']))
            return (receipt is not None and proof.round_id == receipt.round_id
                and proof.allocation_id == receipt.allocation_id
                and proof.demand_id == receipt.demand_id
                and all(getattr(proof, field) == getattr(receipt, field) for field in
                        ('traffic_stop_ref', 'policy_release_ref',
                         'admission_release_ref', 'evidence_ref')))
        except (KeyError, TypeError, ValueError):
            return False
