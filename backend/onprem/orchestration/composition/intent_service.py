from backend.onprem.domain.intents.contracts import CITY_START_REQUEST_PREFIX, PolicyAuthority, ServiceIntent
from backend.onprem.intents.interfaces.configuration import load_configuration
from backend.onprem.storage.journals.audit import operation_audit_sink
import hashlib
from pathlib import Path
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.capacity.configuration import CapacityProfile
from backend.onprem.storage.intents.repository import IntentRepository
from backend.onprem.intents.application.service import IntentService
from backend.onprem.orchestration.observations.intents import CurrentCityObserver, ObservationPorts
from backend.onprem.intents.application.formal_evaluation import ServiceEffectEvaluator
from backend.onprem.orchestration.managed_rounds.intent_setup import ScenarioIterationRunner
from backend.onprem.orchestration.composition.resource_providers import configured_resource_providers
from backend.onprem.orchestration.managed_rounds.managed_decision_inputs import validate_formal_device_runtime


def configured_intent_service(context, *, scenario_service):
    config = load_configuration()
    validate_formal_device_runtime(context, config)
    from backend.onprem.orchestration.composition.census_controllers import configured_current_upfs
    current_upfs=getattr(context,'intent_current_upfs',None) or configured_current_upfs(config)
    authority_config = config.get('authority', {})
    authority = PolicyAuthority(**{name: frozenset(authority_config.get(name, ()))
        for name in PolicyAuthority.__dataclass_fields__})
    from backend.onprem.intents.application.execution import build_registry
    providers = configured_resource_providers(context, config.get('providers', {}))
    registry = build_registry(providers)
    if config.get('native_nf_load') and getattr(context, 'intent_nf_load_reader', None) is None:
        from backend.onprem.intents.observations.nf_load import NativeNfLoadReader
        from backend.onprem.runtime.resources.clients import KubectlResourceClient
        values = dict(config['native_nf_load'])
        kubernetes = KubectlResourceClient(context=values.pop('context'), namespace=values.pop('namespace'))
        context.intent_nf_load_reader = NativeNfLoadReader(kubernetes, **values)
    observer = CurrentCityObserver(ObservationPorts(
        intent_continuous_effect_reader=lambda:getattr(context,'intent_continuous_effect_reader',None),
        intent_continuous_raw_reader=lambda:getattr(context,'intent_continuous_raw_reader',None),
        intent_empty_population_reader=lambda:getattr(context,'intent_empty_population_reader',None),
        intent_nf_load_reader=lambda:getattr(context,'intent_nf_load_reader',None),
        intent_observation_source=lambda:getattr(context,'intent_observation_source',None),
        intent_path_binding_reader=lambda:getattr(context,'intent_path_binding_reader',None),
        intent_resource_telemetry=lambda:getattr(context,'intent_resource_telemetry',None),
        intent_service_routes=lambda:getattr(context,'intent_service_routes',None),
        intent_session_binding_reader=lambda:getattr(context,'intent_session_binding_reader',None),
        placement_service=lambda:getattr(context,'placement_service',None),
        resident_population=lambda:getattr(context,'resident_population',None),
        round_ledger=lambda:getattr(context,'round_ledger',None),
        ue_controller=lambda:getattr(context,'ue_controller',None),
        city_scenario_context=lambda:context), config)
    service_catalog = config.get('service_catalog', config.get('ue_classification', {}).get('service_mapping', {}))
    if service_catalog:
        from backend.onprem.domain.scenarios.workload import SessionWorkloadCompiler
        workload_settings = config.get('session_workload', {})
        if not isinstance(workload_settings, dict):
            raise ContractError('invalid_server_session_workload_configuration')
        compiler = SessionWorkloadCompiler(service_catalog,
            functional_combined_budget_kbps=workload_settings.get('functional_combined_budget_kbps'))
        context.intent_session_workload_compiler = compiler
        resources = getattr(getattr(context, 'round_coordinator', None), 'resources', None)
        if resources is not None:
            resources.session_workload_compiler = compiler
    if config.get('session_inventory') and observer.session_binding_reader is None:
        from backend.onprem.intents.observations.session_bindings import NativeSessionBindingReader
        classification_reader = getattr(context, 'intent_session_classification_reader', None)
        if classification_reader is None and config.get('ue_classification'):
            from backend.onprem.intents.observations.native_sources import NativeUeClassificationReader
            from backend.onprem.runtime.resources.clients import KubectlResourceClient
            from backend.onprem.runtime.ue.free_ran import CONFIG_INIT
            values = dict(config['ue_classification'])
            if values.pop('configuration_sha256', None) != hashlib.sha256(CONFIG_INIT.encode()).hexdigest():
                raise ContractError('ue_classification_initializer_digest_changed')
            kubernetes = KubectlResourceClient(context=values.pop('context'), namespace=values.pop('namespace'))
            classification_reader = NativeUeClassificationReader(kubernetes,
                generation_reader=context.ue_controller.store.current, configuration_source=CONFIG_INIT, **values)
        from backend.onprem.intents.observations.session_bindings import NativeDeviceClassificationReader
        controller = getattr(context, 'ue_controller', None)
        generation_reader = getattr(getattr(controller, 'store', None), 'current', None)
        if callable(generation_reader) and callable(getattr(controller, 'status', None)):
            classification_reader = NativeDeviceClassificationReader(status_reader=controller.status,
                generation_reader=generation_reader, legacy_reader=classification_reader,
                catalogue=config['session_inventory'].get('catalogue', ()))
        qos_provider = providers.get('qos')
        if qos_provider is None:
            raise ContractError('native_session_inventory_requires_configured_smf_client')
        observer.session_binding_reader = NativeSessionBindingReader(qos_provider.api,
            **config['session_inventory'],
            classification_reader=classification_reader,current_upfs=current_upfs)
    from backend.onprem.intents.observations.nf_load import NativeResourceTelemetry
    path_capacity_reader = getattr(context, 'intent_path_capacity_reader', None)
    if path_capacity_reader is None and (config.get('path_capacity_calibrations') or config.get('path_capacity_publication') is True):
        from backend.onprem.runtime.resources.path_capacity import (
            NativeCalibratedPathCapacityReader,
            NativePathHardwareReader,
        )
        if providers.get('qos') is None or getattr(context, 'intent_nf_load_reader', None) is None:
            raise ContractError('path_calibration_requires_current_native_census_and_nf_load')
        def current_sender_load(sessions):
            ledger=context.round_ledger
            opening=ledger.queries.batch_control()
            if not opening.get('roundId') or opening.get('stage') in {'completed','cleaning'}:
                raise ContractError('path_calibration_current_sender_missing')
            raw=ledger.queries.live_snapshot(opening['roundId'])
            if (raw.get('schemaVersion') == 'cityverse.city-scenario-runtime/v1'
                    and raw['requestId'].startswith(CITY_START_REQUEST_PREFIX)):
                _, samples=observer._city_workload_rows(raw,sender_load_only=True)
            else:
                _, rows=observer.city_workload_rows(raw)
                samples=[(key.token,report['direction'],report['senderInterval']) for _,_,report,key,_ in rows]
            rates={}
            intervals=[]
            wanted={s.key.token for s in sessions}
            for token,direction,interval in samples:
                if token not in wanted:
                    continue
                if direction in rates.setdefault(token,{}):
                    raise ContractError('path_calibration_ambiguous_current_sender')
                rates[token][direction]=interval['bits_per_second']
                intervals.append((interval['source_start'],interval['source_end']))
            closing=ledger.queries.batch_control()
            if (opening.get('roundId')!=closing.get('roundId') or opening.get('generation')!=closing.get('generation')
                    or closing.get('stage') in {'completed','cleaning'} or not intervals
                    or set(rates)!=wanted
                    or any(a is None or b is None for a,b in intervals)):
                raise ContractError('path_calibration_current_sender_changed')
            return {'source':'native-current-sender-load/v1','observed_at':min(b for _,b in intervals),'rates_bps':rates}
        path_capacity_reader = NativeCalibratedPathCapacityReader(providers['qos'].api,
            context.intent_nf_load_reader, config.get('path_capacity_calibrations',()),
            hardware_reader=NativePathHardwareReader(context.intent_nf_load_reader.client,
                context.intent_nf_load_reader.targets,resolve_target=getattr(context.intent_nf_load_reader,'resolved_target',None)),offered_reader=current_sender_load,
            publication_store=Path(context.settings.state_file).with_name('intents.sqlite3')
                if config.get('path_capacity_publication') is True else None)
        context.intent_path_capacity_reader=path_capacity_reader
    observer.resource_telemetry = getattr(context, 'intent_resource_telemetry', None) or NativeResourceTelemetry(
        providers, qos_targets=config.get('qos_telemetry_targets'), nf_targets=config.get('nf_telemetry_targets'),
        path_capacity_reader=path_capacity_reader,
        resource_metric_reader=getattr(context, 'intent_resource_metric_reader', None))
    observer.city_capacity_profiles = tuple(CapacityProfile(**row) for row in config.get('capacity_profiles', ()))
    measurement_source_guard = None
    target_rows = config.get('targets', ())
    qos_provider = providers.get('qos')
    calibrated_targets = [row for row in target_rows
        if row.get('measurement_source_target_id') or row.get('calibration_resource_class')]
    qos_trial = qos_provider is not None and any(row.get('action') == 'update_qos' for row in target_rows)
    if calibrated_targets or qos_trial:
        from backend.onprem.intents.application.calibration import NativeCalibrationSourceGuard
        from backend.onprem.runtime.resources.path_capacity import NativePathHardwareReader
        from backend.onprem.domain.intents.proposal_policy import TargetPolicy
        load_reader = getattr(context, 'intent_nf_load_reader', None)
        upf_provider = providers.get('upf')
        if calibrated_targets and (load_reader is None or qos_provider is None
                or upf_provider is None and any(row.get('action') != 'resize_nf' for row in calibrated_targets)):
            raise ContractError('native_calibration_source_readers_required')
        hardware_reader = (NativePathHardwareReader(load_reader.client, load_reader.targets)
            if calibrated_targets else None)
        measurement_source_guard = NativeCalibrationSourceGuard(load_reader, hardware_reader, qos_provider.api,
            upf_provider.api if upf_provider is not None else None,
            tuple(TargetPolicy(**row) for row in target_rows), observer.city_capacity_profiles)
    if calibrated_targets:
        if upf_provider is not None:
            upf_provider.calibration_guard=measurement_source_guard.check_request
        if providers.get('kubernetes') is not None:
            providers['kubernetes'].calibration_guard=measurement_source_guard.check_request
    planner = getattr(context, 'intent_planner', None)
    discussion_model = (getattr(context, 'intent_discussion_model', None)
        or getattr(planner, 'model', None))
    if planner is None:
        from backend.onprem.domain.intents.proposal_policy import ResourceBudget, TargetPolicy
        from backend.onprem.intents.planning.proposals import build_resource_planner
        from backend.onprem.agents.model.model_client import OpenAIClient, OpenAIError
        client = getattr(discussion_model, 'client', None)
        if client is None and (discussion_model is None or config.get('budgets')):
            try:
                client = OpenAIClient.from_env()
            except OpenAIError:
                client = None
        if client is not None and config.get('budgets'):
            planner = build_resource_planner(client=client, authority=authority, registry=registry,
                budgets={key: ResourceBudget(**value) for key, value in config['budgets'].items()},
                targets=tuple(TargetPolicy(**value) for value in config.get('targets', ())),
                profiles=tuple(CapacityProfile(**value) for value in config.get('capacity_profiles', ())),
                **({'measurement_source_guard':measurement_source_guard} if measurement_source_guard is not None else {}))
        if discussion_model is None and client is not None:
            # Discussing missing capacity does not require commissioning a
            # native budget or granting execution authority. Reuse this same
            # existing client and keep the read-only port separate.
            from backend.onprem.agents.model.model_tools import ResponsesToolModel
            discussion_model = (getattr(planner, 'model', None)
                or ResponsesToolModel(client))
    context.intent_discussion_model = discussion_model
    database = Path(context.settings.state_file).with_name('intents.sqlite3')
    repository = IntentRepository(database)
    def admission():
        if context.application_shutting_down or context.maintenance_blocked():
            raise ContractError('city_runtime_not_available')
        if not context.runtime_policy_clear():
            raise ContractError('native_policy_ownership_unresolved')
    def protected_intents():
        # Only live contracts are read; evidence/report archives are never consulted.
        return (ServiceIntent.from_dict({k: v for k, v in record.items() if k in ServiceIntent.__dataclass_fields__})
                for _owner, record in repository.iter_active() if 'text' not in record)
    if config.get('native_nf_services'):
        from backend.onprem.intents.observations.native_sources import NativeNfServiceInventoryReader
        from backend.onprem.intents.observations.session_bindings import NativeKubernetesObserver
        from backend.onprem.runtime.resources.clients import KubectlResourceClient
        values=dict(config['native_nf_services'])
        kubernetes=KubectlResourceClient(context=values.pop('context'),namespace=values.pop('namespace'))
        context.intent_nf_service_inventory_reader=NativeNfServiceInventoryReader(kubernetes,
            observer.session_binding_reader,city_bindings_reader=observer.native_city_bindings,
            active_intents=protected_intents,**values)
        provider=providers.get('kubernetes')
        if provider is None or config.get('providers',{}).get('kubernetes',{}).get('observer_origin'):
            raise ContractError('native_nf_services_requires_local_kubernetes_provider')
        provider.service_reader=NativeKubernetesObserver(kubernetes,pod_allowlist=provider.pods,
            service_inventory_reader=context.intent_nf_service_inventory_reader).services
    evaluator = ServiceEffectEvaluator(protected_intents=protected_intents,
        maximum_regression_percent=config.get('maximum_protected_regression_percent', 5))
    from backend.onprem.orchestration.scenario_runs.intent_traffic import IntentScenarioTrafficAdapter, IntentLeaseCallbacks
    from backend.onprem.orchestration.scenario_runs.intent_traffic import IntentScenarioAttachmentAdapter
    traffic = IntentScenarioTrafficAdapter(context.round_ledger, repository, scenario_service)
    attachment = IntentScenarioAttachmentAdapter(scenario_service, repository,
        transition_adapter=getattr(context, "intent_scenario_transition_adapter", None))
    pretraffic=getattr(context,'intent_pre_traffic_admission',None)
    admission_coordinator=getattr(context,'intent_admission_coordinator',None)
    from backend.onprem.intents.application.admission import configured_baseline_device_admission
    baseline_pretraffic=configured_baseline_device_admission(context,config,authority)
    if baseline_pretraffic is not None:
        pretraffic=baseline_pretraffic
    if config.get('requires_pre_traffic_admission') is True:
        if admission_coordinator is None:
            qos_api=getattr(providers.get('qos'),'api',None)
            if qos_api is not None and all(hasattr(qos_api,k) for k in ('origin','timeout')):
                from backend.onprem.runtime.policy.pending_admission import PendingAdmissionCoordinator
                from backend.onprem.runtime.resources.clients import FixedOriginSmfAdmissionApi
                admission_coordinator=PendingAdmissionCoordinator(FixedOriginSmfAdmissionApi(qos_api.origin,
                    timeout=qos_api.timeout))
        # Model-driven pretraffic selection is retired; explicit deterministic
        # admission remains separate from proposal-only city demand discussion.
    from backend.onprem.intents.application.city_demand_workspace import CityIntentApplicationService
    from backend.onprem.storage.city.demands import CityIntentRepository
    city_intents = CityIntentApplicationService(CityIntentRepository(repository.path),
        source=getattr(context, 'city_demand_source', None))
    service = IntentService(repository, city_intents=city_intents, audit_sink_factory=lambda operation_id: operation_audit_sink(database, operation_id), authority=authority, observer=observer, planner=planner,
        scenario_adapter=attachment,
        registry=registry, evaluator=evaluator, admission=admission, traffic_port=traffic,
        pre_traffic_admission=pretraffic,
        requires_pre_traffic_admission=config.get('requires_pre_traffic_admission') is True,
        admission_coordinator=admission_coordinator,
        population_coordinator=getattr(context,'intent_population_coordinator',None))
    callbacks = IntentLeaseCallbacks(service)
    context.intent_traffic_restorer = callbacks.request_release
    context.intent_traffic_renewer = callbacks.renew
    if service.population_coordinator is None and config.get('population'):
        from backend.onprem.orchestration.commission.intent_population import build_native_population_coordinator
        service.population_coordinator=build_native_population_coordinator(context,config,service)
    empty_reader=getattr(service.population_coordinator,'current_empty_proof',None)
    if callable(empty_reader):
        observer.empty_population_reader=empty_reader
    service.resource_configuration = config
    from backend.onprem.runtime.ue.placed_upfs import configure_placed_upfs, current_placement_cohort
    from backend.onprem.orchestration.managed_rounds.replacement_admission import ReplacementAdmissionPort
    def replacement_key(ticket, handle):
        return ReplacementAdmissionPort.from_service(service).current_binding(ticket, handle)
    configure_placed_upfs(getattr(getattr(context, 'ue_controller', None), 'driver', None),
                          config, providers.get('upf'), lambda: current_placement_cohort(context, replacement_key))
    service.scenario_iteration_runner = ScenarioIterationRunner(service, context,
        config.get('scenario_ai_iteration'))
    if config.get('operator_local') is not None:
        from backend.onprem.intents.interfaces.operator import LocalOperatorPort
        service.operator_local_port=LocalOperatorPort(service,config['operator_local'],path_reader=path_capacity_reader)
    round_authority = getattr(getattr(context, 'round_ledger', None), 'authority', None)
    configure_native_source = getattr(round_authority, 'configure_native_intent_repository', None)
    if callable(configure_native_source):
        configure_native_source(service.repository)
    from backend.onprem.intents.planning.capacity_policy_validator import CapacityPolicyValidator
    validator = getattr(service.planner, 'validator', None)
    if type(validator) is CapacityPolicyValidator:
        validator.managed_intent_guard = service.scenario_iteration_runner._current_managed_intent
    return service
