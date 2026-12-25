"""Project the resident roster with positions from the current round."""


class ResidentPopulationService:
    def __init__(self, context):
        self.context = context

    def snapshot(self):
        snapshot = self.context.resident_population.snapshot()
        # The repository only publishes an allocated demand location after confirmation.
        for row in snapshot['residents']:
            row['positionSource'] = 'demand' if row['position'] is not None else 'bootstrap'
        commission = self.context.bootstrap_commission
        if commission is None or not snapshot['residents']:
            return snapshot
        city = commission.city
        roster = city.profile(city.definition.ues.identity_profile_ref, 'identity')
        bootstrap = {ue.ue_id: ue.bootstrap_position for ue in roster.identities}
        current = self.context.scenario_service.control.store.current() or {}
        active = current.get('stage') in ('starting', 'running', 'cleaning')
        by_ue = {d['ueId']: d for d in current.get('startupReceipt', {}).get('demands', ())} if active else {}
        for row in snapshot['residents']:
            ue = row['citizenId']
            demand = by_ue.get(ue)
            if demand:
                row.update(status='allocated', scenarioId=current['roundId'], position=demand.get('position'),
                           positionSource=demand.get('positionSource'), allocation={'scenarioId': current['roundId']})
            else:
                point = bootstrap.get(ue)
                row['position'] = {'x': point.x, 'y': point.y} if point else None
        for row in snapshot['residents']:
            ue, bootstrap_state = row['citizenId'], self.context.city_bootstrap
            if bootstrap_state.residents.get(ue, {}).get('podName') and bootstrap_state.resident_state(ue) != 'registered':
                row['status'] = 'unavailable'
        for status in ('available', 'allocated', 'unavailable'):
            snapshot[status] = sum(row['status'] == status for row in snapshot['residents'])
        return snapshot
