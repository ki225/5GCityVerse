"""Plan serving gNB assignments and qualify startup attempts against observed evidence."""


from collections import defaultdict
from decimal import Decimal, localcontext
from fractions import Fraction

from backend.onprem.domain.city.definitions import DEFAULT_COVERAGE_RADIUS_M, Position, Value


class Distance(Value):
    """Ordering is exact over binary64 input values; decimal metres is display only."""
    from_position: Position
    to_position: Position
    metres: str
    squared_numerator: str
    squared_denominator: str


def distance(left, right):
    squared = sum((Fraction(a) - Fraction(b)) ** 2 for a, b in ((left.x, right.x), (left.y, right.y)))
    with localcontext() as context:
        context.prec = 40
        metres = str((Decimal(squared.numerator) / Decimal(squared.denominator)).sqrt())
    return squared, Distance(left, right, metres, str(squared.numerator), str(squared.denominator))


def deployed_gnb_cells(compiled):
    """Compiled deployed cells: bootstrap.selectedGnbId first, then additionalGnbIds."""
    bootstrap = compiled['bootstrap']
    cells = {row['id']: row for row in compiled['city']['gnbs']}
    order = [bootstrap['selectedGnbId'], *bootstrap.get('additionalGnbIds', ())]
    if len(set(order)) != len(order) or any(i not in cells or 'networkIndex' not in cells[i] for i in order):
        raise ValueError('compiled deployed gNB set is inconsistent')
    return [cells[i] for i in order]


def public_registration(row):
    return {key: value for key, value in row.items()
            if key not in ('reattachFromUid', 'targetGnbId', 'servingGnbId')}


def with_sessions(rows, bindings, census=None, supis=None, establishing=None, releasing=None):
    """Registration rows with PDU Session state, and unmatched SMF contexts for this roster.

    `bindings` is the scenario journal (UE ID -> (Pod UID, PDU Session ID)), `census` the SMF's
    {(SUPI, PDU Session ID)} or None when unavailable, and `supis` maps UE ID -> SUPI.
    Local choice: a journal entry or registration receipt needs current SMF confirmation.
    An in-flight (Pod UID, PDU Session ID) is pending until its binding is written.
    `releasing` maps UE ID -> old Pod UID while that Pod is being replaced; only its journalled session
    is then awaiting release rather than residual. This is not evidence that release succeeded.
    User Plane activation is not consulted: a PDU Session can be established with it deactivated
    (3GPP TS 23.501 §5.6.8).
    """
    by_owner = defaultdict(set)
    for owner, session_id in census or ():
        by_owner[owner].add(session_id)
    residuals = [] if census is not None else None
    result = []
    for row in rows:
        row = dict(row)
        ue = row['ueId']
        ids = by_owner[supis[ue]] if census is not None else set()
        bound = bindings.get(ue)
        journal = bool(row.get('podUid')) and bound is not None and bound[0] == row['podUid']
        if row['state'] != 'registered':
            row.pop('sessionState', None)
        elif census is None:
            row.update(sessionState='unknown', sessionEvidence='smf-unavailable')
        elif journal or row.get('sessionState') == 'active':
            claimed = bound[1] if journal else row.get('registrationPduSessionId')
            if claimed is None:
                # Older active receipts lack an ID. Do not guess among multiple contexts.
                present = bool(ids)
                if len(ids) > 1:
                    row['residualPduSessionsUnknown'] = True
                ids.clear()
            else:
                present = str(claimed) in ids
                ids.discard(str(claimed))
            row.update(sessionState='active' if present else 'absent', sessionEvidence='smf-sm-context-inventory')
        elif row.get('sessionState'):
            row['sessionEvidence'] = 'registration-receipt'
        if residuals is not None:
            pending = establishing and establishing.get(ue)
            if (pending and row['state'] == 'registered' and pending[0] == row.get('podUid')
                    and pending[1] in ids):
                row['pendingPduSessionId'] = pending[1]
                if row.get('sessionState') != 'active':
                    row.update(sessionState='pending', sessionEvidence='smf-sm-context-inventory')
                ids.remove(pending[1])
            if (releasing and journal and row['state'] == 'pending'
                    and releasing.get(ue) == row['podUid'] and str(bound[1]) in ids):
                row['releasingPduSessionId'] = str(bound[1])
                ids.remove(str(bound[1]))
            residuals.extend(dict(ueId=ue, pduSessionId=i) for i in sorted(ids))
        result.append(row)
    if not residuals and any(r.get('residualPduSessionsUnknown') for r in result):
        residuals = None
    return result, residuals


def selected_gnb(bootstrap, deployed, position):
    if bootstrap.access_mode == 'fixed-logical-association':
        return next(row for row in deployed if row['id'] == bootstrap.gnb_id)
    if bootstrap.access_mode != 'nearest-deployed-gnb':
        raise ValueError('unsupported bootstrap access mode')
    return min(deployed, key=lambda row: (distance(position, Position(*row['position']))[0], row['id']))


def in_coverage(cell, position):
    radius = cell.get('coverageRadiusM', DEFAULT_COVERAGE_RADIUS_M)
    return distance(position, Position(*cell['position']))[0] <= Fraction(radius) ** 2


def eligible_cells(bootstrap, deployed, position, service_ids=()):
    if bootstrap.access_mode == 'fixed-logical-association':
        deployed = [row for row in deployed if row['id'] == bootstrap.gnb_id]
    elif bootstrap.access_mode != 'nearest-deployed-gnb':
        raise ValueError('unsupported bootstrap access mode')
    required = set(service_ids)
    return sorted((row for row in deployed if required <= set(row['serviceIds']) and in_coverage(row, position)),
                  key=lambda row: (distance(position, Position(*row['position']))[0], row['id']))


def assign_bootstrap_gnbs(definition, identity, compiled):
    """Return {ue_id: gnb_id} for every identity in the roster."""
    deployed = deployed_gnb_cells(compiled)
    selected = definition.bootstrap.gnb_id
    if deployed[0]['id'] != selected:
        raise ValueError('compiled bootstrap gNB differs from the city definition')
    result = {}
    for ue in identity.identities:
        if ue.bootstrap_position is None and definition.bootstrap.access_mode == 'nearest-deployed-gnb':
            raise ValueError('nearest-deployed-gnb requires bootstrapPosition for ' + ue.ue_id)
        result[ue.ue_id] = selected_gnb(definition.bootstrap, deployed, ue.bootstrap_position)['id']
    return result


def commission_serving_gnb(commission, ue_id):
    """Compiled cell (id/workload/...) the given commissioned UE registers through."""
    city = commission.city
    identity = city.profile(city.definition.ues.identity_profile_ref, 'identity')
    gnb_id = assign_bootstrap_gnbs(city.definition, identity, commission.compiled)[ue_id]
    return next(row for row in commission.compiled['city']['gnbs'] if row['id'] == gnb_id)
