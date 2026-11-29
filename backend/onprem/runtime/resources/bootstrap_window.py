"""Close the bootstrap census against the same fenced journal cut."""
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
from contextvars import ContextVar
from copy import deepcopy
from datetime import datetime, timezone
import json
import logging


logger = logging.getLogger(__name__)
_BOOTSTRAP_CURRENT_NATIVE_WINDOW = ContextVar('bootstrap-current-native-projection', default=None)
_BOOTSTRAP_CLOSING_NATIVE_WINDOW = ContextVar('bootstrap-native-closing-continuity', default=None)


class BootstrapNativeWindow:
    """One bootstrap call's native opening and mandatory fresh physical close.

    This is not a receipt cache: no result may leave the enclosing bootstrap
    capture before close, and a closed/revoked window cannot be reused.
    """
    def __init__(self, commission, inventory, opening, journals, close_reader, *, deadline_at=None, runtime_proof=None):
        from backend.onprem.domain.intents.infrastructure import wire
        self.commission = commission
        self.policy = json.dumps(wire(inventory.policy), sort_keys=True, allow_nan=False)
        self._opening = json.dumps(opening, sort_keys=True, allow_nan=False)
        self._journals = json.dumps(journals, sort_keys=True, allow_nan=False)
        self._close_reader, self._checks = close_reader, []
        self._active, self._closed = True, False
        self._inventory, self._deadline_at = inventory, deadline_at
        self._projection_run, self._closed_complete = None, False
        self._projection_used = False
        self._app_qualification = None
        self._closing_json = None
        self.runtime_proof = runtime_proof

    def current_scope(self, *, deadline_at):
        """Same worker/call projection privilege; never reconstructible from JSON."""
        from contextlib import contextmanager
        from datetime import datetime, timezone
        from threading import get_ident
        @contextmanager
        def scope():
            if (not self._active or self._closed or self._projection_used
                    or not isinstance(deadline_at,datetime) or not isinstance(self._deadline_at,datetime)
                    or deadline_at.tzinfo is None
                    or self._deadline_at.tzinfo is None
                    or not datetime.now(timezone.utc) < deadline_at <= self._deadline_at
                    or _BOOTSTRAP_CURRENT_NATIVE_WINDOW.get() is not None
                    or _BOOTSTRAP_CLOSING_NATIVE_WINDOW.get() is not None):
                raise EvidenceConflict('Active bounded bootstrap projection window required')
            run = object()
            self._projection_used = True
            self._projection_run = run
            token = _BOOTSTRAP_CURRENT_NATIVE_WINDOW.set((self,run,deadline_at,get_ident()))
            try:
                yield self
                # A collector converts failed closing reads into an explicit
                # partial result. Preserve those issues, rather than masking
                # them with a second scope-exit exception. No closing attempt
                # at all is still a protocol violation.
                if not self._closed or (self._closed_complete and not self._active):
                    raise EvidenceUnavailable('Bootstrap projection window did not close completely')
                if self._closed_complete and datetime.now(timezone.utc) >= deadline_at:
                    raise EvidenceUnavailable('Bootstrap projection exceeded its observation deadline')
            finally:
                self._projection_run = None
                _BOOTSTRAP_CURRENT_NATIVE_WINDOW.reset(token)
        return scope()

    @staticmethod
    def check_census_read(inventory, preceding, *, deadline_at):
        """Inside a projection, only its physical close may read Kubernetes again."""
        if _BOOTSTRAP_CURRENT_NATIVE_WINDOW.get() is not None:
            raise EvidenceConflict('Use the native census opening of the active observation window')
        if _BOOTSTRAP_CLOSING_NATIVE_WINDOW.get() is not None:
            BootstrapNativeWindow.current_continuity_deadline(inventory, preceding, deadline_at=deadline_at)

    @staticmethod
    def check_capacity_cut(commission, inventory, observation_cut, *, deadline_at):
        """The read-only capacity path must consume this run's physical and journal openings."""
        if _BOOTSTRAP_CLOSING_NATIVE_WINDOW.get() is not None:
            raise EvidenceUnavailable('Capacity cannot start during the physical close')
        active = _BOOTSTRAP_CURRENT_NATIVE_WINDOW.get()
        if active is None:
            return
        window = active[0]
        if window._closed or observation_cut is None:
            raise EvidenceConflict('Active observation requires its explicit capacity cut')
        physical, journals = observation_cut
        if physical is None or physical is not window.runtime_proof:
            raise EvidenceConflict('Capacity requires the original physical opening')
        cutoff = window.current_projection_deadline(commission, inventory, json.loads(physical.native_json))
        if not isinstance(deadline_at, datetime) or deadline_at.tzinfo is None:
            raise EvidenceIntegrityFault('Invalid capacity deadline')
        if cutoff is None or datetime.now(timezone.utc) >= deadline_at:
            raise EvidenceUnavailable('Capacity observation window expired')
        if deadline_at > cutoff:
            raise EvidenceConflict('Capacity deadline exceeds the original observation window')
        if json.dumps(journals, sort_keys=True, allow_nan=False) != window._journals:
            raise EvidenceUnavailable('Capacity opening journals changed during observation')

    @staticmethod
    def check_projection_journals(pairs, *, ledger=None, upf=None):
        """Any journals supplied to a projection must start at its sealed opening."""
        active = _BOOTSTRAP_CURRENT_NATIVE_WINDOW.get()
        if active is None or (pairs is None and ledger is None and upf is None):
            return
        expected = json.loads(active[0]._journals)
        if pairs is not None:
            if not isinstance(pairs, dict) or set(pairs) != set(expected):
                raise EvidenceUnavailable('Projection journal sources differ from the observation window')
            openings = {name: pair.get('opening') for name, pair in pairs.items() if isinstance(pair, dict)}
            if json.dumps(openings, sort_keys=True, allow_nan=False) != active[0]._journals:
                raise EvidenceUnavailable('Projection journal opening differs from the observation window')
        for name, pair in (('city-allocations', ledger), ('upf-journal', upf)):
            if pair is not None and (not isinstance(pair, dict) or name not in expected
                    or pair.get('opening') != expected[name] or pairs is not None and pair != pairs[name]):
                raise EvidenceUnavailable('Projection ledger differs from the observation window')

    @staticmethod
    def current_projection_deadline(commission, inventory, receipt, *, now=None):
        """A sealed same-call receipt member, not a larger generic freshness age."""
        from datetime import datetime, timezone
        from threading import get_ident
        from backend.onprem.domain.intents.infrastructure import wire
        active = _BOOTSTRAP_CURRENT_NATIVE_WINDOW.get()
        if active is None:
            return None
        window,run,deadline_at,thread = active
        observed_now = datetime.now(timezone.utc) if now is None else now
        if (type(window) is not BootstrapNativeWindow or not window._active
                or window._projection_run is not run or thread != get_ident()
                or commission is not window.commission or inventory is not window._inventory
                or datetime.now(timezone.utc) >= deadline_at
                or not isinstance(observed_now,datetime) or observed_now.tzinfo is None
                or observed_now >= deadline_at
                or window._closed and not window._closed_complete
                or json.dumps(wire(inventory.policy),sort_keys=True,allow_nan=False) != window.policy
                or json.dumps(receipt,sort_keys=True,allow_nan=False) != window._opening):
            raise EvidenceConflict('Current bootstrap projection receipt or operation changed')
        return deadline_at

    @staticmethod
    def current_continuity_deadline(inventory, receipt, *, deadline_at):
        """Only the original member during its same-call physical closing."""
        from datetime import datetime, timezone
        from threading import get_ident
        from backend.onprem.domain.intents.infrastructure import wire
        active = _BOOTSTRAP_CLOSING_NATIVE_WINDOW.get()
        if active is None:
            return None
        window,run,cutoff,thread = active
        if (type(window) is not BootstrapNativeWindow or not window._active
                or window._projection_run is not run or thread != get_ident()
                or not window._closed or window._closed_complete
                or inventory is not window._inventory or deadline_at != cutoff
                or datetime.now(timezone.utc) >= cutoff
                or json.dumps(wire(inventory.policy),sort_keys=True,allow_nan=False) != window.policy
                or json.dumps(receipt,sort_keys=True,allow_nan=False) != window._opening):
            raise EvidenceUnavailable('Bootstrap closing continuity member or operation changed')
        return cutoff

    def journal_openings(self):
        if not self._active or self._closed:
            raise EvidenceConflict('Bootstrap native window already consumed')
        return json.loads(self._journals)

    def application_capture(self, reader, opening, *, deadline_at):
        from datetime import datetime,timezone
        from backend.onprem.runtime.scenarios.traffic_absence import NativeApplicationCensusReader,_CurrentApplicationCapture
        cutoff=self.current_projection_deadline(self.commission,self._inventory,opening)
        if (type(reader) is not NativeApplicationCensusReader or self._app_qualification is not None
                or cutoff is None or deadline_at>cutoff or reader.namespace!=self.commission.namespace
                or getattr(reader.driver,'context',None)!=self.commission.context):
            logger.warning('Bootstrap application scope blocked readerExact=%s alreadyIssued=%s cutoffAvailable=%s deadlineWithinCut=%s namespaceMatches=%s contextMatches=%s nowBeforeCutoff=%s',
                type(reader) is NativeApplicationCensusReader,self._app_qualification is not None,
                cutoff is not None,cutoff is not None and deadline_at<=cutoff,
                getattr(reader,'namespace',None)==self.commission.namespace,
                getattr(getattr(reader,'driver',None),'context',None)==self.commission.context,
                cutoff is not None and datetime.now(timezone.utc)<cutoff)
            raise EvidenceIntegrityFault('Exact current bootstrap application reader required')
        run = self._projection_run
        def live():
            active = _BOOTSTRAP_CURRENT_NATIVE_WINDOW.get()
            if (active is None or active[0] is not self or active[1] is not run
                    or self.current_projection_deadline(self.commission,self._inventory,opening) != cutoff):
                raise EvidenceConflict('Active same-call bootstrap application scope required')
        self._app_qualification=_CurrentApplicationCapture(reader,opening,deadline_at,self._projection_run,live,
            (self.commission.city.definition.city_id,self.commission.city.config_revision,'city'))
        return self._app_qualification

    def _close_application_sources(self, *, before, after, journal_pairs):
        """Validate the application receipt against the closing native and writer cuts."""
        qualification=self._app_qualification
        expected={'city-allocations','application-journal','upf-journal','intent-journal',
                  'resident-population','runtime-generations'}
        if (qualification is None or qualification.minted or not self._closed_complete
                or self._closing_json is None or before!=after or set(journal_pairs)!=expected
                or {k:v['opening'] for k,v in journal_pairs.items()}!=json.loads(self._journals)):
            raise EvidenceUnavailable('Complete bootstrap application closing witness required')
        fenced_capacity_journals(journal_pairs,json.loads(self._closing_json))
        def closed():
            qualification.live_check()
            if not self._closed_complete or self._closing_json is None:
                raise EvidenceUnavailable('Bootstrap application closing was revoked')
        qualification.closing_check=closed
        receipt = json.loads(qualification.receipt_json) if qualification.receipt_json else None
        qualification.assert_receipt(receipt)
        closed()
        return qualification

    def closed_application_capture(self, snapshot, *, before, after, journal_pairs):
        """Mint the bootstrap absence witness once, after every source closes."""
        from backend.onprem.runtime.sources.services import CurrentSessionCapture
        qualification = self._close_application_sources(before=before, after=after, journal_pairs=journal_pairs)
        return CurrentSessionCapture._from_closed_bootstrap_app(snapshot,qualification=qualification,
            source_cut_json=json.dumps(dict(native=json.loads(self._closing_json),
                journals=journal_pairs,authority=after),sort_keys=True,allow_nan=False))

    def opening(self, commission, inventory, *, owners=False, configmaps=False):
        from backend.onprem.domain.intents.infrastructure import wire
        if (not self._active or self._closed or commission is not self.commission or inventory is not self._inventory
                or json.dumps(wire(inventory.policy), sort_keys=True, allow_nan=False) != self.policy):
            raise EvidenceConflict('Bootstrap native window scope changed')
        value = json.loads(self._opening)
        active = _BOOTSTRAP_CURRENT_NATIVE_WINDOW.get()
        if self._projection_used or active is not None:
            if active is None or active[0] is not self:
                raise EvidenceConflict('Opening belongs to another active observation')
            self.current_projection_deadline(commission, inventory, value)
        elif self._deadline_at is not None and datetime.now(timezone.utc) >= self._deadline_at:
            raise EvidenceUnavailable('Bootstrap native opening has expired')
        if (value.get('schemaVersion') != 'cityverse.native-city-census/v1'
                or value.get('complete') is not True
                or value.get('scope', {}).get('context') != commission.context
                or value.get('scope', {}).get('namespace') != commission.namespace
                or owners and value.get('ownersComplete') is not True
                or configmaps and value.get('configmapsComplete') is not True):
            raise EvidenceConflict('Complete matching bootstrap native opening required')
        return value

    def check_on_close(self, check):
        if not self._active or self._closed:
            raise EvidenceConflict('Bootstrap native window already consumed')
        self._checks.append(check)

    def close(self, commission, inventory):
        opening = self.opening(commission, inventory)
        self._closed = True
        # The NEW closing receipt is independently captured/validated on its
        # original generic path, not enrolled into the opening's privilege.
        active = _BOOTSTRAP_CURRENT_NATIVE_WINDOW.get()
        token = _BOOTSTRAP_CURRENT_NATIVE_WINDOW.set(None)
        closing_token = _BOOTSTRAP_CLOSING_NATIVE_WINDOW.set(active)
        try:
            value = self._close_reader()
            if type(value) is not dict or value.get('complete') is not True:
                raise EvidenceUnavailable('Complete fresh bootstrap native closing required')
            if (not opening.get('evidenceRef') or value.get('continuityFrom') != opening['evidenceRef']
                    or not value.get('evidenceRef') or value['evidenceRef'] == opening['evidenceRef']
                    or value.get('schemaVersion') != opening['schemaVersion'] or value.get('scope') != opening['scope']):
                raise EvidenceConflict('Physical closing must continue the original native census')
            for check in self._checks:
                check(deepcopy(value))
        finally:
            _BOOTSTRAP_CLOSING_NATIVE_WINDOW.reset(closing_token)
            _BOOTSTRAP_CURRENT_NATIVE_WINDOW.reset(token)
        cutoff = active[2] if active is not None else self._deadline_at
        if cutoff is not None and datetime.now(timezone.utc) >= cutoff:
            raise EvidenceUnavailable('Bootstrap physical close exceeded its observation deadline')
        self._closing_json=json.dumps(value,sort_keys=True,allow_nan=False)
        self._closed_complete = True
        return deepcopy(value)

    def revoke(self):
        self._active = False

from backend.onprem.core.time_codec import iso_datetime
from backend.onprem.core.journal_sources import CAPACITY_JOURNAL_SOURCES


class CapacityJournalSource:
    """Read existing authority with an explicit, trusted controller catalog.

    This is not another ledger. Catalogs are the configured controller templates,
    not values supplied by an observation request or by the accounting policy.
    """
    def __init__(self, repository, *, templates=None, target_sites=None, target_pods=None, slots=None,
                 round_authority=None):
        self.repository = repository
        self.templates = deepcopy(templates or {})
        self.target_sites = deepcopy(target_sites or {})
        self.target_pods = deepcopy(target_pods or {})
        self.slots = deepcopy(slots or {})
        self.round_authority = round_authority

    def capacity_census(self, *, deadline_at):
        from backend.onprem.domain.intents.infrastructure import digest
        value = self.repository.capacity_census(deadline_at=deadline_at)
        if self.round_authority is not None:
            cut = self.round_authority.native_dispatch_census(deadline_at=deadline_at)
            value['roundDispatch'] = {k: v for k, v in cut.items() if k != 'observedAt'}
        value['accountingCatalog'] = dict(templates=deepcopy(self.templates), targetSites=deepcopy(self.target_sites),
            targetPods=deepcopy(self.target_pods))
        from backend.onprem.domain.intents.contracts import compact_json_digest
        live_slots, demands = set(), set()
        for row in value.get('tables', {}).get('scenario_applications', []):
            instance = row['value']
            request = instance['request']
            base = self.slots.get(instance['slotId'])
            if (row['id'] != instance['instanceId'] or base is None
                    or (instance['scenarioRunId'], instance['demandId']) in demands
                    or instance['state'] != 'removed' and instance['slotId'] in live_slots
                    or request['slotDigest'] != compact_json_digest(base)
                    or request['profileDigest'] != compact_json_digest(self.templates[base['template_id']])
                    or request['siteId'] != self.target_sites[instance['slotId']]
                    or instance['slot'] != dict(base, pod_name=instance['instanceId'],
                        service_name=instance['instanceId'], endpoint_id=instance['instanceId'])):
                raise ValueError('scenario_application_catalog_mismatch')
            demands.add((instance['scenarioRunId'], instance['demandId']))
            if instance['state'] != 'removed':
                live_slots.add(instance['slotId'])
            value['accountingCatalog']['targetSites'][row['id']] = request['siteId']
            value['accountingCatalog']['targetPods'][row['id']] = instance['slot']['pod_name']
        value['revision'] = digest({k: v for k, v in value.items() if k not in {'revision', 'observedAt'}})
        return value


def fenced_capacity_journals(receipts, native):
    """Closed writer-source universe; policy cannot omit a configured writer."""
    from backend.onprem.domain.intents.infrastructure import digest
    if not isinstance(receipts, dict) or set(receipts) != CAPACITY_JOURNAL_SOURCES:
        raise ValueError('capacity_writer_source_missing')
    result = {}
    for source, pair in receipts.items():
        if not isinstance(pair, dict) or set(pair) != {'opening', 'closing'}:
            raise ValueError('capacity_writer_fence_missing')
        opening, closing = pair['opening'], pair['closing']
        for value in (opening, closing):
            if (value.get('complete') is not True or value.get('source') != source
                    or value.get('schemaVersion') != 'cityverse.capacity-journal-census/v1'
                    or value.get('revision') != digest({k: v for k, v in value.items() if k not in {'revision', 'observedAt'}})):
                raise ValueError('capacity_writer_census_invalid')
        if (opening['revision'] != closing['revision']
                or iso_datetime(opening['observedAt'], normalize_z=False) > iso_datetime(native['openedAt'], normalize_z=False)
                or iso_datetime(closing['observedAt'], normalize_z=False) < iso_datetime(native['closedAt'], normalize_z=False)
                or iso_datetime(closing['observedAt'], normalize_z=False) > datetime.now(timezone.utc)):
            raise ValueError('capacity_writer_drift_or_clock_conflict')
        result[source] = closing
    return result
