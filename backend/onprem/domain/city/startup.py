"""Plan serving gNB assignments and qualify startup attempts against observed evidence."""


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
