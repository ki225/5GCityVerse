"""One explicit composition root for commissioned city infrastructure."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import os
import time

from backend.onprem.domain.intents.infrastructure import InfrastructurePolicy
from backend.onprem.intents.application.execution import invoke


POLICY_ENV = 'CITYVERSE_ONPREM_CITY_INFRASTRUCTURE_POLICY_FILE'


def registered_af_policy_inventory(path):
    """Read the actual mandatory journal set; an empty set is never invented."""
    from backend.onprem.domain.intents.infrastructure import digest
    from backend.onprem.storage.core.connection import open_db
    from backend.onprem.storage.core import sql as native_sql
    from backend.onprem.storage.core.sql import execute as execute_statement
    path = Path(path)
    if not path.is_absolute() or path.is_symlink() or not path.is_file():
        raise ValueError('Mandatory AF journal inventory is unavailable')
    raw = path.read_bytes()
    if len(raw) > 1048576:
        raise ValueError('Mandatory AF inventory exceeds size bound')
    manifest = json.loads(raw)
    paths = manifest.get('journals')
    if (manifest.get('version') != 1 or not isinstance(paths, list) or not paths
            or len(paths) > 128 or any(not isinstance(p, str) for p in paths)):
        raise ValueError('Complete mandatory AF journal inventory required')
    selected = [Path(p) for p in paths]
    if (any(not p.is_absolute() or p.is_symlink() or not p.is_file() for p in selected)
            or len({str(p.resolve()) for p in selected}) != len(selected)):
        raise ValueError('AF journal identity is unavailable or duplicated')
    journals, items = [], []
    for target in selected:
        before = target.stat()
        with open_db(target, mode='ro', timeout=2) as database:
            execute_statement(database, native_sql.Query.SAFETY_67)
            rows = execute_statement(database, native_sql.Query.SAFETY_31).fetchall()
        after = target.stat()
        if (before.st_dev, before.st_ino) != (after.st_dev, after.st_ino) or len(rows) > 10000:
            raise ValueError('AF journal identity changed or census exceeds bound')
        identity = str(target.resolve())
        seen = set()
        for identifier, document in rows:
            value = json.loads(document)
            if not isinstance(identifier, str) or not identifier or identifier in seen or not isinstance(value, dict):
                raise ValueError('AF journal census is malformed')
            seen.add(identifier)
            items.append({'journal': identity, 'id': identifier, 'record': value})
        journals.append({'identity': identity, 'digest': digest(sorted(tuple(row) for row in rows)),
                         'record_count': len(rows)})
    if path.read_bytes() != raw:
        raise ValueError('Mandatory AF inventory changed during census')
    return {'source': 'registered-af-policy-journals/v1', 'complete': True,
            'observed_at': time.time(), 'manifest_digest': digest(manifest),
            'journals': journals, 'records': items}


def configure_city_policy_reader(context, repository):
    """Pure read ports for resident-preserving policy release evidence."""
    from backend.onprem.runtime.policy.city_release import CityPolicyReleaseReader
    from backend.onprem.core.errors import ActuationBlocked
    from backend.onprem.core.settings import PROJECT_ROOT
    service = context.intent_service
    try:
        provider = service.registry.get('update_qos').provider
    except ActuationBlocked as error:
        raise ValueError('Native exact-session policy reader is unavailable') from error
    if not callable(getattr(provider, 'current_policy', None)):
        raise ValueError('Native exact-session policy reader is unavailable')
    manifest = Path(os.environ.get('CITYVERSE_ONPREM_POLICY_JOURNAL_INVENTORY',
                                   PROJECT_ROOT / '.tmp' / 'onprem-policy-journal-inventory.json'))
    return CityPolicyReleaseReader(command_authority_reader=repository.release_authority,
        scenario_operations=service.repository.scenario_operations,
        operation_reader=service.repository.operation, qos_state=service.repository.qos_state,
        current_policy=provider.current_policy,
        round_reader=lambda round_id: context.round_ledger.queries.live_snapshot(round_id),
        af_inventory_reader=lambda: registered_af_policy_inventory(manifest))


def load_city_infrastructure_policy(environ=None):
    """Private operator configuration only; no request or default policy."""
    value = (os.environ if environ is None else environ).get(POLICY_ENV)
    if not value:
        return None
    target = Path(value)
    if not target.is_absolute() or target.is_symlink() or not target.is_file():
        raise ValueError('Private absolute city infrastructure policy file required')
    with target.open('rb') as stream:
        raw = stream.read(1048577)
    if len(raw) > 1048576:
        raise ValueError('City infrastructure policy exceeds size limit')
    return InfrastructurePolicy.from_dict(json.loads(raw))


@dataclass
class CityInfrastructureBundle:
    policy: object = None
    inventory: object = None
    native_demand: object = None
    native_release: object = None
    provisioner: object = None
    authority: object = None
    lifecycle: object = None
    release_workflow: object = None
    allocation_demand: object = None
    completion: object = None
    native_ports: object = None
    configuration_error: str | None = None

    def _observation_deadline(self):
        from backend.onprem.runtime.scenarios.engine import remaining_timeout
        context = getattr(self.inventory, 'bootstrap_context', None)
        commission = getattr(context, 'bootstrap_commission', None)
        budget = (commission.observation_operation_timeout_ms / 1000
                  if commission is not None else 5)
        return datetime.now(timezone.utc) + timedelta(seconds=remaining_timeout(budget))

    def commissioned(self):
        if self.configuration_error is not None or self.policy is None:
            return False
        native_commissioned = getattr(self.native_ports, 'commissioned', None)
        if not callable(native_commissioned) or native_commissioned() is not True:
            return False
        required = ((self.inventory, 'read_baseline'), (self.inventory, 'backing_capacity'),
            (self.inventory, 'resource_context'), (self.native_demand, 'session_context'),
            (self.native_demand, 'prepare_demand'), (self.native_demand, 'observe_demand'),
            (self.native_release, 'release'), (self.native_release, 'readback'),
            (self.provisioner, 'ensure_active'), (self.lifecycle, 'wake'),
            (self.release_workflow, 'release'), (self.allocation_demand, 'release_demand'),
            (self.completion, 'consume_pending'),
            (getattr(self.completion, 'native_verifier', None), 'verify'))
        return all(callable(getattr(port, method, None)) for port, method in required)

    def admission_policy(self):
        if not self.commissioned():
            raise ValueError('City infrastructure is not commissioned')
        return dict(catalog_ref=dict(self.policy.catalog_ref), budget_ref=dict(self.policy.budget_ref),
                    commissioning_ref=dict(self.policy.source_ref))

    async def resource_snapshot(self, allocation_id, identifiers):
        return await invoke(self.inventory.resource_context, allocation_id, tuple(identifiers),
            deadline_at=self._observation_deadline())

    async def session_snapshot(self, allocation_id, identifiers):
        return await invoke(self.native_demand.session_context, allocation_id, tuple(identifiers),
            deadline_at=self._observation_deadline())

    async def start(self):
        if self.commissioned():
            await self.completion.reconcile_completed_population()
            await self.completion.consume_pending()

    async def close(self):
        if self.lifecycle is not None:
            await self.lifecycle.close()
        if self.allocation_demand is not None:
            await self.allocation_demand.close()


def configured_city_infrastructure(context, repository, *, native_factory=None, environ=None):
    """Create ports without native dispatch or database initialization."""
    bundle = CityInfrastructureBundle()
    try:
        policy = load_city_infrastructure_policy(environ)
        if policy is None:
            bundle.configuration_error = 'infrastructure.not_configured'
            return bundle
        bundle.policy = policy
        from backend.onprem.intents.application.infrastructure import CityInfrastructureService
        from backend.onprem.intents.application.allocation_admission import CityDemandAuthority
        from backend.onprem.intents.application.allocation_release import DemandReleaseWorkflow
        from backend.onprem.orchestration.managed_rounds.round_completion import RoundCompletionConsumer
        from backend.onprem.orchestration.scenario_runs.city_lifecycle import CityDemandLifecycle
        from backend.onprem.orchestration.scenario_runs.city_lifecycle import ScenarioDemandReleaseAdapter
        from backend.onprem.domain.city.projections import city_values
        if native_factory is None:
            from backend.onprem.orchestration.composition.census_controllers import configured_native_city_ports
            from functools import partial
            from backend.onprem.orchestration.composition.observation_sources import compose_pinned_observation_sources
            native_factory = partial(configured_native_city_ports, observation_sources=lambda:
                compose_pinned_observation_sources(context, context.city_observation_configuration))
        context.city_release_command_reader = repository.release_authority
        context.city_policy_release_reader = configure_city_policy_reader(context, repository)
        commission = getattr(context, 'bootstrap_commission', None)
        if commission is None:
            raise ValueError('infrastructure.compiled_bootstrap_required')
        # Logical core component names are NOT Kubernetes workload names.
        # Require the trusted rendered-manifest adapter's exact mapping instead
        # of guessing release prefixes or restoring the retired fixed topology.
        from backend.onprem.domain.city.startup import deployed_gnb_cells
        expected_ids = {row['name'] for row in commission.compiled['compiledCity']['coreComponents']}
        expected_ids.update(cell['id'] for cell in deployed_gnb_cells(commission.compiled))
        workload_reader = getattr(getattr(context, 'bootstrap_ports', None), 'required_workloads', None)
        if callable(workload_reader):
            names = workload_reader(commission)
        elif getattr(context, 'city_observation_configuration', None) is not None:
            # Formal deployment already closes this exact renderer mapping.
            # BootstrapPorts' legacy optional hook is not the source of truth.
            from backend.onprem.orchestration.composition.observation_sources import compose_pinned_observation_sources
            sources = compose_pinned_observation_sources(context, context.city_observation_configuration)
            rows = sources['manifest_binding']['workloads']
            if {row['componentId'] for row in rows} != expected_ids:
                raise ValueError('infrastructure.compiled_workload_mapping_invalid')
            names = tuple(row['workloadName'] for row in rows)
        else:
            raise ValueError('infrastructure.compiled_workload_mapping_required')
        if (type(names) is not tuple or len(names) != len(expected_ids)
                or len(set(names)) != len(names) or any(not isinstance(n, str) or not n for n in names)):
            raise ValueError('infrastructure.compiled_workload_mapping_invalid')
        context.city_required_manifest = names
        native = native_factory(context, policy, repository)
        bundle.native_ports = native
        bundle.inventory, bundle.native_demand = native.inventory, native.demand
        bundle.native_release = native.release_port
        bundle.provisioner = CityInfrastructureService(repository, context.intent_service,
                                                       policy, bundle.inventory)
        bundle.release_workflow = DemandReleaseWorkflow(repository, native.release_port)
        bundle.completion = RoundCompletionConsumer(repository, context.round_ledger, native.verifier,
            resident_population=context.resident_population,
            resident_native_reader=lambda: context.round_coordinator.resources.resident_native,
            generation_reader=context.ue_controller.store.current)
        bundle.authority = CityDemandAuthority(repository, context.intent_service, catalog_reader=city_values,
            allocation_provisioner=bundle.provisioner, release_workflow=bundle.release_workflow,
            commissioning=bundle.commissioned)
        bundle.lifecycle = CityDemandLifecycle(context, repository=repository, authority=bundle.authority,
                                              native=native.demand, policy=policy)
        bundle.allocation_demand = ScenarioDemandReleaseAdapter(context, repository=repository,
            authority=bundle.authority, completion=bundle.completion, policy=policy)
        return bundle
    except (ValueError, TypeError, OSError, KeyError):
        bundle.configuration_error = 'infrastructure.not_configured'
        return bundle
