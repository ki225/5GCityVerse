"""Read-only admission accounting over current census and durable dispatches."""
from backend.onprem.errors import EvidenceUnavailable


def pending_ue_targets(states, commands):
    """Count identities, not observations: one UE occupies at most one slot.

    An uncertain send still occupies its slot after restart or an absence
    observation. Only fresh correlated registration settles it; absence is not
    evidence that the send never happened. Typed not-sent receipts do not occupy
    a dispatch slot, though independent pending/unknown census evidence does.
    """
    pending = {ue for ue, state in states.items() if state in {'pending', 'unknown'}}
    for key, command in commands.items():
        if not key.startswith('ue:'):
            continue
        ue = key[3:]
        if ue not in states or command.get('state') not in {'prepared', 'dispatch-unknown', 'not-sent'}:
            raise EvidenceUnavailable('Bootstrap dispatch journal scope or state is unknown')
        if command['state'] in {'prepared', 'dispatch-unknown'} and states[ue] != 'registered':
            pending.add(ue)
    return frozenset(pending)
