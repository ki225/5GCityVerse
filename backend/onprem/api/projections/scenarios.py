from copy import deepcopy
from collections.abc import Mapping
import asyncio
from backend.onprem.core.errors import ApplicationError


def public_topology_revision(value):
    """Serialize only canonical bounded ordinals; malformed values remain unknown."""
    from backend.onprem.domain.city.definitions import parse_topology_revision
    if type(value) is int:
        return str(value) if 1 <= value <= 9223372036854775807 else None
    try:
        parse_topology_revision(value)
    except ValueError:
        return None
    return value

def public_spatial_record(value):
    """Detach public spatial records without changing persisted integer revisions."""
    if not isinstance(value, Mapping):
        return None
    result = deepcopy(value)
    if 'topologyRevision' in result:
        result['topologyRevision'] = public_topology_revision(result['topologyRevision'])
    for name in ('resolution', 'placementDemand'):
        if name in result:
            result[name] = public_spatial_record(result[name])
    return result

def strategy_capabilities():
    """Public service routes are presentation metadata, not native authority."""
    return {"formalAiEndpoint": "/api/intents/submit", "formalAiRequiresContract": True}

def project_submission(value):
    if isinstance(value, dict) and 'entries' in value:
        return {**value, 'entries': [project_submission(row) for row in value['entries']]}
    return {k: v for k, v in value.items() if not k.startswith('_')} if isinstance(value, dict) else value


async def with_runtime_discussion(context, value, *, run_id=None):
    if not isinstance(value, dict) or 'orchestration' in value:
        return value
    run_id = run_id or value.get('roundId') or value.get('scenarioRunId')
    if run_id and context.city_demand_workspace:
        try:
            discussion = await asyncio.to_thread(context.city_demand_workspace.repository.discussion_for_run, run_id)
        except ApplicationError as error:
            if error.status != 404:
                raise
        else:
            return dict(value, orchestration=discussion)
    return value
