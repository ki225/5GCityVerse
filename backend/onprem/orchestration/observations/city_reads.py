"""Serve city reads through a shared, concurrent observation capture."""
from __future__ import annotations
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
import threading
import time

from backend.onprem.core.errors import EvidenceError
from backend.onprem.runtime.sources.bootstrap_configuration import configured_infra


class CityObservabilityReader:
    def __init__(self, driver, round_queries, *, projection, inventory_reader=None, nodes_reader=None, config=None, topology_revision=None, clock=time.time):
        self.driver, self.round_queries, self.clock = driver, round_queries, clock
        self.projection = projection
        if config is None:
            from backend.onprem.runtime.sources.bootstrap_configuration import configured_city
            self.config, self.revision = configured_city()
        else:
            self.config, self.revision = config, topology_revision
        self.topology_digest = hashlib.sha256(json.dumps(self.config, sort_keys=True).encode()).hexdigest()
        self.inventory_reader = inventory_reader or (lambda: self._read('pods,deployments,statefulsets'))
        self.nodes_reader = nodes_reader or (lambda: self._read('nodes', namespaced=False))
        self.lock, self.cached, self.expires = threading.Lock(), None, 0
        self.health_expires, self.health = 0, None

    def _read(self, resource, *, namespaced=True):
        from backend.onprem.runtime.sources.kubernetes import read_inventory
        return read_inventory(self.driver, resource, namespaced=namespaced)

    def snapshot(self):
        with self.lock:
            if self.cached is not None and time.monotonic() < self.expires:
                return deepcopy(self.cached)
            if self.health is None or time.monotonic() >= self.health_expires:
                try:
                    observed = self.clock()  # Start of collection, never response time.
                    inventory = self.inventory_reader()
                    try:
                        nodes = self.nodes_reader()
                    except Exception:
                        nodes = None  # Workload readiness still useful without node-list RBAC.
                    namespace = self.driver.namespace
                    self.health = self.projection.health(inventory, nodes, self.config, namespace, observed)
                except Exception:
                    self.health = (self.projection.unknown_health(self.config), [], {})
                self.health_expires = time.monotonic() + 15
            infra, pods, node_sites = self.health
            paths, scope, reason = [], None, 'round_observation_unavailable'
            try:
                raw = self.round_queries.live_snapshot()
                paths, scope, reason = self.projection.paths(raw, self.config, pods, node_sites, self.clock(), topology_revision=self.revision)
                current = self.round_queries.control_snapshot()
                if any(current.get(k) != raw.get(k) for k in ('roundId', 'generation', 'populationRevision', 'stage')):
                    paths, scope, reason = [], None, 'round_scope_changed'
            except Exception:
                paths, scope, reason = [], None, 'round_observation_unavailable'
            self.cached = self.projection.observability(
                self.revision, self.topology_digest, scope, infra, paths, reason,
                city_id=self.config['cityId'], config_digest=self.config['configDigest'],
                )
            self.expires = time.monotonic() + 5
            return deepcopy(self.cached)

class CityInfraReader:
    """Coalesces clicks into one bounded namespace read; no background polling."""
    def __init__(self, read_pods, namespace, config=None, *, projection):
        self.read_pods, self.namespace = read_pods, namespace
        self.projection = projection
        self.config = config or configured_infra()
        self.lock, self.cached, self.expires = threading.Lock(), None, 0

    def snapshot(self):
        with self.lock:
            if self.cached is not None and time.monotonic() < self.expires:
                return deepcopy(self.cached)
            observed = datetime.now(timezone.utc).isoformat()
            self.cached = self.projection.infrastructure(
                self.read_pods(), self.config, self.namespace, observed)
            self.expires = time.monotonic() + 5
            return deepcopy(self.cached)


def configure_city_queries(context, projection):
    from backend.onprem.runtime.sources.kubernetes import NativeTopologySource
    from yaml import YAMLError
    source = NativeTopologySource.from_context(context)
    context.city_access_catalog = None
    try:
        from backend.onprem.runtime.sources.bootstrap_configuration import configured_city_views
        config, city = configured_city_views()
        context.city_access_catalog = projection.catalog(city)
        revision = config['configRevision']
        context.city_infra_reader = (CityInfraReader(source.read_pods, context.ue_controller.driver.namespace, config=config, projection=projection)
                                     if source is not None else None)
        context.city_observability_reader = CityObservabilityReader(context.ue_controller.driver, context.round_ledger.queries, config=config, topology_revision=revision, projection=projection)
    except (OSError, KeyError, AttributeError, ValueError, TypeError, YAMLError, EvidenceError):
        # Invalid optional presentation configuration never authorizes runtime work.
        context.city_infra_reader = None
        context.city_observability_reader = None

import math


class _Run:
    __slots__ = ('done', 'result', 'error', 'sharers')

    def __init__(self):
        self.done = threading.Event()
        self.result = self.error = None
        self.sharers = 1


class SingleFlight:
    def __init__(self, monotonic=time.monotonic):
        self._monotonic = monotonic
        self._lock = threading.Lock()
        self._running = None   # run currently executing
        self._next = None      # run that starts when `_running` ends; led by its first joiner
        self.runs = 0          # executed runs (diagnostic)

    def run(self, function, *, deadline):
        """Return function()'s result for this caller, sharing one execution with concurrent callers.

        deadline is an absolute monotonic time; waiting for another owner counts against it.
        """
        if type(deadline) not in (int, float) or not math.isfinite(deadline):
            raise ValueError('Finite capture deadline required')
        with self._lock:
            if self._running is None:
                mine = self._running = _Run()
                leader, previous = True, None
            elif self._next is None:
                mine = self._next = _Run()
                leader, previous = True, self._running
            else:
                mine, leader, previous = self._next, False, None
                mine.sharers += 1
        if not leader:
            self._wait(mine, deadline)
            return self._outcome(mine)
        if previous is not None:
            self._wait_to_lead(previous, mine, deadline)
        try:
            with self._lock:
                self.runs += 1
            mine.result = function()
        except BaseException as error:
            mine.error = error
        finally:
            with self._lock:
                if self._running is mine:
                    # The queued run (if any) becomes the owner atomically: nobody can start a parallel run.
                    self._running, self._next = self._next, None
            mine.done.set()
        return self._outcome(mine)

    def _wait(self, run, deadline):
        while not run.done.wait(timeout=max(0.0, min(.05, deadline - self._monotonic()))):
            if self._monotonic() >= deadline:
                raise TimeoutError('City capture owner did not finish before this caller deadline')

    def _wait_to_lead(self, previous, mine, deadline):
        while not previous.done.wait(timeout=max(0.0, min(.05, deadline - self._monotonic()))):
            if self._monotonic() < deadline:
                continue
            with self._lock:
                if self._running is mine:
                    return  # promoted at the last moment: this caller now owns the run
                if self._next is mine:
                    self._next = None
                    if mine.sharers > 1:  # sharers asked for a run that will not start; they may retry
                        mine.error = TimeoutError('Capture owner left before its run started')
                        mine.done.set()
            raise TimeoutError('City capture owner did not finish before this caller deadline')

    @staticmethod
    def _outcome(run):
        if run.error is not None:
            raise run.error
        return run.result
