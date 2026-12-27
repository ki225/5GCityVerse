"""Read network status from bootstrap results, the Kubernetes watch and direct rounds."""
import asyncio
from backend.onprem.core.settings import SLICES
from backend.onprem.core.time_codec import epoch_millis
from backend.onprem.api.network.daily_observation_projection import public_daily_observation


class NetworkQueries:
    def __init__(self, context):
        self.context = context

    def observed_status(self):
        bootstrap = self.context.city_bootstrap
        current, census, establishing, releasing = bootstrap.network_evidence()
        report = bootstrap.snapshot(current.get('sessions'), census, establishing, releasing)
        active = current.get('stage') in ('starting','running','cleaning')
        # Without an SMF census the journal and receipts are history, so live session counts are unknown.
        known = report['existingPduSessionCount'] is not None
        traffic = set(current.get('traffic', ())) if active else set()
        rows = [dict(row, deviceId=row['ueId'], slice=bootstrap.bindings[row['ueId']][1].native_access_slice,
                     registered=row['state'] == 'registered',
                     pduEstablished=row.get('sessionState') == 'active' if known else None,
                     trafficVerified=row['ueId'] in traffic) for row in report['perUe']]
        slices = {s: dict(registered=sum(r['slice'] == s and r['registered'] for r in rows),
                          pduEstablished=sum(r['slice'] == s and r['pduEstablished'] for r in rows) if known else None)
                  for s in SLICES}
        return dict(status=report['state'], requested=len(rows), registered=report['registeredUes'],
            pduEstablished=report['existingPduSessionCount'], trafficVerified=len(traffic), perUe=rows, slices=slices,
            residualPduSessions=report['residualPduSessions'],
            observedAt=current.get('observedAt') if active else bootstrap.observed,
            generation=current.get('generation', 0), infrastructureReady=report['infrastructureReady'],
            evidenceSources=['kube-cache', 'resident-registration'], ranHealth=None,
            errors=[report['message']] if report.get('error') else [])

    def runtime_status(self, observed=None):
        ue = self.observed_status() if observed is None else observed
        commission = self.context.bootstrap_commission
        return dict(mode='onprem', runtimeSelector='kubeadm', status='ready' if ue['infrastructureReady'] else 'degraded',
            ai=self.context.service.ai_runtime_status(), ue=ue, runtimeUe=ue,
            kubernetes=dict(configured=bool(commission), mutationsEnabled=self.context.resident_renderer is not None,
                namespace=commission.namespace if commission else None, context=commission.context if commission else None,
                status=ue['status'], detail='; '.join(ue['errors'])),
            free5gc=dict(configured=bool(commission), status=ue['status'], ranHealth=None, detail='; '.join(ue['errors'])),
            persistence=dict(type='sqlite', path=str(self.context.resident_population.path)))

    async def snapshot(self, *, include_daily=True):
        ue = await asyncio.to_thread(self.observed_status)
        metrics = dict(registeredUeCount=ue['registered'], pduSessionCount=ue['pduEstablished'],
            trafficVerified=ue['trafficVerified'], throughputMbps=None, latencyMs=None,
            timestamp=epoch_millis(), dataSource='resident-registration')
        slices = [dict(type=k, **v) for k,v in ue['slices'].items()]
        core = dict(connected=ue['infrastructureReady'], status=ue['status'], registeredUes=[
            r for r in ue['perUe'] if r['registered']], metrics=metrics, slices=slices, checkedAt=ue['observedAt'],
            source=ue['evidenceSources'], error='; '.join(ue['errors']), ranHealth=None, ue=ue)
        if include_daily:
            core['dailyNativeObservation'] = public_daily_observation(
                await self.context.service.daily_native_observation(ue))
        return dict(free5gc=core, metrics=metrics, slices=slices)
