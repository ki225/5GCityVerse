"""Product functions grouped by responsibility; composed by orchestration.composition.bootstrap."""
from __future__ import annotations

from pathlib import Path
import hashlib
import json
import os




def configured_owned_native_teardown(config,*,reader,authority_guard):
    """Compose from trusted private runtime configuration, never an HTTP payload.

    `smf_sbi` and `pcf_sbi` require an origin; no internal login token is used.
    """
    from backend.onprem.runtime.teardown.owned import OwnedNativeTeardown
    from backend.onprem.runtime.teardown.sources import SbiEndpoint
    from backend.onprem.runtime.teardown.sources import StandardSbiTeardownHttp
    from backend.onprem.storage.journals.teardown import TeardownJournal
    if not isinstance(config,dict) or not {'journal_file','smf_sbi','pcf_sbi'}<=set(config) or set(config)-{'journal_file','smf_sbi','pcf_sbi','amf_sbi'}:
        raise ValueError('Complete private owned-native teardown configuration required')
    journal=Path(config['journal_file'])
    if not journal.is_absolute() or journal.is_symlink():
        raise ValueError('Private absolute teardown journal path required')
    def endpoint(value):
        if not isinstance(value,dict) or not {'origin'}<=set(value) or set(value)-{'origin','timeout_seconds'}:
            raise ValueError('Invalid standard SBI configuration')
        return SbiEndpoint(value['origin'],timeout_seconds=value.get('timeout_seconds',10))
    return OwnedNativeTeardown(reader,StandardSbiTeardownHttp(endpoint(config['smf_sbi']),endpoint(config['pcf_sbi']),
        endpoint(config['amf_sbi']) if config.get('amf_sbi') else None),
        TeardownJournal(journal),authority_guard=authority_guard)


def configured_owned_native_teardown_adapter(context,*,round_id,source,native_config,mutation_guard):
    """Private DI entry point; the owning cleanup path supplies its existing shared guard."""
    from backend.onprem.runtime.teardown.owned import CurrentDrainAuthority
    from backend.onprem.runtime.teardown.owned import OwnedNativeTeardownAdapter
    authority=CurrentDrainAuthority(context.round_ledger,context.intent_service.repository,context.ue_controller.store)
    return OwnedNativeTeardownAdapter(source,authority,round_id,native_config=native_config,mutation_guard=mutation_guard,
        port_factory=configured_owned_native_teardown)


def configured_owned_native_teardown_factory(context,environment):
    """Local lazy composition; absent configuration enables no native writes.

    All source URLs, NF selectors, credentials references and four-UPF mappings
    come from a private startup file, never intent/API input.
    Context services are resolved at drain time after application composition.
    """
    from backend.onprem.runtime.teardown.sources import FixedOriginOamRead
    from backend.onprem.runtime.teardown.sources import NativeTeardownSource
    from backend.onprem.runtime.teardown.sources import ProtectedNf
    from backend.onprem.runtime.teardown.sources import SbiEndpoint
    from backend.onprem.core.errors import TeardownBlocked
    from backend.onprem.runtime.teardown.sources import UpfReadBinding
    filename=environment.get('CITYVERSE_ONPREM_NATIVE_TEARDOWN_CONFIG_FILE')
    if filename is None:return None
    if not isinstance(filename,str) or not filename:
        raise ValueError('Private native teardown configuration path required')
    path=Path(filename)
    def read_private(path,limit):
        if (not path.is_absolute() or path.is_symlink() or not path.is_file()
                or (os.name!='nt' and path.stat().st_mode&0o077)):
            raise TeardownBlocked('Private native teardown configuration/credential reference is unsafe')
        with path.open('rb') as stream:raw=stream.read(limit+1)
        if len(raw)>limit:raise TeardownBlocked('Private native teardown file exceeds bound')
        return raw
    def seal():return hashlib.sha256(read_private(path,1024*1024)).hexdigest()
    raw=read_private(path,1024*1024)
    digest=hashlib.sha256(raw).hexdigest()
    config=json.loads(raw)
    required={'schema','native','smf_read','amf_read','pcf_read','upfs','protected_nfs'}
    if not required<=set(config) or set(config)-required-{'host_cri','registry_read'} or config['schema']!='owned-native-teardown-configuration/v1':
        raise ValueError('Complete pinned native teardown composition required')
    def endpoint(value):
        if not isinstance(value,dict) or 'origin' not in value or set(value)-{'origin','timeout_seconds'}:
            raise ValueError('Exact native read endpoint configuration required')
        return SbiEndpoint(value['origin'],timeout_seconds=value.get('timeout_seconds',5))
    amf,pcf=endpoint(config['amf_read']),endpoint(config['pcf_read'])
    smf_config=config['smf_read']
    if set(smf_config)!={'origin'}:raise ValueError('Exact native SMF QER read reference required')
    from backend.onprem.runtime.resources.clients import FixedOriginSessionQerApi
    smf=FixedOriginSessionQerApi(smf_config['origin'])
    upfs=tuple(UpfReadBinding(**row) for row in config['upfs'])
    protected=tuple(ProtectedNf(**row) for row in config['protected_nfs'])
    current_upfs=None
    if 'registry_read' in config:
        registry=config['registry_read']
        if not isinstance(registry,dict) or set(registry)!={'origin'}:
            raise ValueError('Exact private registry read authority required')
        from backend.onprem.runtime.sources.upf import CurrentUpfSource
        from backend.onprem.domain.intents.action_contracts import CommissionedUpfRegistry
        from backend.onprem.runtime.resources.clients import NativeControllerClient, FixedOriginUpfControlApi
        control=FixedOriginUpfControlApi(NativeControllerClient(registry['origin']))
        current_upfs=CurrentUpfSource(CommissionedUpfRegistry(control.current_registry),require_service_descriptors=False)
    host_binding=None
    if 'host_cri' in config:
        from backend.onprem.runtime.sources.host_cri import HostCriBinding
        host_binding=HostCriBinding(**config['host_cri'])
    if any(n.process_identity=='host_cri' for n in protected)!=(host_binding is not None):
        raise ValueError('Explicit protected SMF selector and host CRI binding must both be commissioned')
    def factory(snapshot,mutation_guard):
        if seal()!=digest:raise TeardownBlocked('Pinned native teardown configuration changed')
        from backend.onprem.orchestration.census.collection import NativeObservation
        collector=context.ue_controller.adapter
        if not isinstance(collector,NativeObservation) or collector.driver is not context.ue_controller.driver:
            raise TeardownBlocked('Owned teardown requires the existing native collector and sole UE driver')
        host_reader=None
        if host_binding is not None:
            from backend.onprem.runtime.sources.host_cri import HostCriProcessIdentityReader, FixedNodeMetadataRead
            host_reader=HostCriProcessIdentityReader(host_binding,FixedNodeMetadataRead(
                getattr(context.ue_controller.driver,'_metadata_pod_reader',None),host_binding))
        source=NativeTeardownSource(smf_api=smf,oam=FixedOriginOamRead(amf,pcf),collector=collector,
            driver=context.ue_controller.driver,upfs=upfs,protected_nfs=protected,
            configuration_seal=digest,configuration_seal_reader=seal,host_process_reader=host_reader,current_upfs=current_upfs)
        return configured_owned_native_teardown_adapter(context,round_id=snapshot['roundId'],source=source,
            native_config=config['native'],mutation_guard=mutation_guard)
    return factory
