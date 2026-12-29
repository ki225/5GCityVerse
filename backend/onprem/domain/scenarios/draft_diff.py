"""Compare an editable scenario draft with the demands a round actually executed.

The comparison baseline is what the round observed (the serving gNB each UE
registered on), never what the earlier draft expected. A baseline that is
failed or unknown is reported as such and is never treated as "unchanged".
"""
from __future__ import annotations

SCHEMA = 'cityverse.draft-diff/v1'
COMPARED = ('serviceId', 'traffic', 'qualityLevel', 'continuityRequirement', 'position', 'priority', 'useCase')
# A field missing from a demand frozen before the field existed compares as its default.
DEFAULTS = {'priority': 'normal'}


def _executed_gnb(rows):
    """Serving gNB the UE really used in the base round, or None when unknown."""
    seen = {r.get('actualGnbId') for r in rows if r.get('actualGnbId') and r.get('state') != 'failed'}
    return next(iter(seen)) if len(seen) == 1 else None


def draft_diff(draft_demands, base_demands, base_rows, target_gnb):
    """Return the change list of a draft against a base round.

    draft_demands / base_demands: serviceDemands of the draft and of the base round's own draft.
    base_rows: the base round's startupReceipt demand rows (carry actualGnbId).
    target_gnb(demand) -> gNB id the draft would use for that demand, or None when it cannot be derived.
    A submit in P1 replaces the whole round, so every UE restarts whatever the list says.
    """
    base = {d['demandId']: d for d in base_demands}
    draft = {d['demandId']: d for d in draft_demands}
    items = []
    for demand_id, row in draft.items():
        if demand_id not in base:
            items.append(dict(kind='added', demandId=demand_id, ueId=row['ueId']))
            continue
        fields = [k for k in COMPARED if row.get(k, DEFAULTS.get(k)) != base[demand_id].get(k, DEFAULTS.get(k))]
        items.append(dict(kind='modified' if fields else 'unchanged', demandId=demand_id, ueId=row['ueId'],
                          **({'fields': fields} if fields else {})))
    for demand_id, row in base.items():
        if demand_id not in draft:
            items.append(dict(kind='removed', demandId=demand_id, ueId=row['ueId']))
    rows_by_ue, draft_by_ue = {}, {}
    for r in base_rows:
        rows_by_ue.setdefault(r['ueId'], []).append(r)
    for row in draft.values():
        draft_by_ue.setdefault(row['ueId'], []).append(row)
    for ue_id, rows in draft_by_ue.items():
        if ue_id not in rows_by_ue:
            continue  # a new UE has no serving gNB to move from
        before, after = _executed_gnb(rows_by_ue[ue_id]), target_gnb(rows[0])
        if before is None:
            items.append(dict(kind='baseline_unknown', ueId=ue_id, targetGnbId=after, interrupts=False))
        elif after is not None and after != before:
            items.append(dict(kind='reattach', ueId=ue_id, baseGnbId=before, targetGnbId=after, interrupts=True))
    counts = {}
    for item in items:
        counts[item['kind']] = counts.get(item['kind'], 0) + 1
    return dict(schemaVersion=SCHEMA, mode='replace', restartsAllUes=True, items=items, counts=counts)
