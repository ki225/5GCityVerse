"""Project city infrastructure and round state from the shared Kubernetes cache."""
from datetime import datetime, timezone
import hashlib
import json
import time


class CityReads:
    def __init__(self, context, projection, config):
        self.context = context
        self.projection = projection
        self.config = config
        self.namespace = context.bootstrap_commission.namespace
        self.digest = hashlib.sha256(json.dumps(config, sort_keys=True).encode()).hexdigest()

    def inventory(self, *kinds):
        cache = self.context.kube_cache
        return {'items': [row for kind in kinds for row in cache.list(kind)]}

    def infrastructure(self):
        return self.projection.infrastructure(self.inventory('Pod'), self.config, self.namespace,
                                              datetime.now(timezone.utc).isoformat())

    def observability(self):
        now = time.time()
        revision = self.config['configRevision']
        cache, kinds = self.context.kube_cache, ('Pod', 'Deployment', 'StatefulSet')
        # An empty site is only "not deployed" when every workload watch is synced and error-free.
        listed = set(kinds) <= set(cache.synced) and not any(k in cache.errors for k in kinds)
        infra, _, _ = self.projection.health(self.inventory(*kinds),
            self.inventory('Node'), self.config, self.namespace, now, listed=listed)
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
