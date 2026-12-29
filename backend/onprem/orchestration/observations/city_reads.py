"""Project city infrastructure and round state from the shared Kubernetes cache."""
from datetime import datetime, timezone
import hashlib
import json
import time

from backend.onprem.runtime.scenarios.nf_inventory import nf_costs


class CityReads:
    def __init__(self, context, projection, config):
        self.context = context
        self.projection = projection
        self.config = config
        self.namespace = context.bootstrap_commission.namespace
        self.digest = hashlib.sha256(json.dumps(config, sort_keys=True).encode()).hexdigest()

    def inventory(self, *kinds):
        cache = self.context.kube_cache
        # Typed Kubernetes lists omit kind on individual items. Preserve the
        # cache key when combining them without mutating shared objects.
        return {'items': [dict(row, kind=kind) for kind in kinds for row in cache.list(kind)]}

    def watched(self, *kinds):
        cache = self.context.kube_cache
        return cache.synced.issuperset(kinds) and not any(kind in cache.errors for kind in kinds)

    def infrastructure(self):
        if not self.watched('Pod'):
            raise ValueError('Pod watch unavailable')
        return self.projection.infrastructure(self.inventory('Pod'), self.config, self.namespace,
                                              datetime.now(timezone.utc).isoformat())

    def observability(self):
        now = time.time()
        revision = self.config['configRevision']
        kinds = ('Pod', 'Deployment', 'StatefulSet')
        if self.watched(*kinds):
            infra, _, _ = self.projection.health(self.inventory(*kinds),
                self.inventory('Node'), self.config, self.namespace, now)
        else:
            infra = self.projection.unknown_health(self.config)
        sites = nf_costs(self.context, {})['sites']
        for row in infra:
            if row['id'] in sites:
                row['nfCapacity'] = sites[row['id']]
        current = self.context.scenario_service.control.store.current() or {}
        paths, scope, reason = self.projection.paths(current, self.config,
                                                      topology_revision=revision)
        return self.projection.observability(revision, self.digest, scope, infra, paths, reason,
            city_id=self.config['cityId'], config_digest=self.config['configDigest'])


def configure_city_queries(context, projection):
    from backend.onprem.domain.city.projections import city_projection, infra_from_compiled
    context.city_access_catalog = context.city_infra_reader = context.city_observability_reader = None
    if context.bootstrap_commission:
        values = context.bootstrap_commission.compiled
        config, city = infra_from_compiled(values), city_projection(values)
        reads = CityReads(context, projection, config)
        context.city_access_catalog = projection.catalog(city)
        context.city_infra_reader = reads.infrastructure
        context.city_observability_reader = reads.observability
