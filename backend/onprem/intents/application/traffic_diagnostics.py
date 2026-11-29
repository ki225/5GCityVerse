"""Bounded diagnostics for Intent traffic admission; never expose remote text."""
from backend.onprem.core.errors import ContractError
from backend.onprem.core.errors import ApplicationError
from backend.onprem.domain.scenarios.demand import RoundUnavailable, ScenarioRequestError
from backend.onprem.core.errors import RoundConflict
from backend.onprem.domain.scenarios.traffic_contract import TrafficAdmissionBlocked
from backend.onprem.core.errors import EvidenceUnavailable, RoundRuntimeBlocked

TRAFFIC_STAGES=frozenset({'request_validation','generator_admission','current_lease_read','lease_binding',
    'scenario_admission','spatial_readiness','round_admission','traffic_start','reservation_decode','reservation_readiness'})


CODES=frozenset({'INTENT_TRAFFIC_LEASE_INVALID','INTENT_TRAFFIC_SCOPE_CHANGED','RUNTIME_UNAVAILABLE',
    'SPATIAL_RAN_UNAVAILABLE','STALE_CITY_TOPOLOGY','TRAFFIC_GENERATOR_LIMIT_UNAVAILABLE',
    'TRAFFIC_GENERATOR_LIMIT_EXCEEDED','INVALID_SCENARIO_ALLOCATION','UE_LIMIT_EXCEEDED',
    'EMPTY_TRAFFIC_REQUEST','STRATEGY_DISABLED','NEEDS_SERVICE_INTENT'})


TYPES={t:t.__name__ for t in (ApplicationError,RoundConflict,RoundUnavailable,ScenarioRequestError,
    TrafficAdmissionBlocked,EvidenceUnavailable,RoundRuntimeBlocked,ContractError,
    ValueError,TypeError,KeyError,AttributeError,RuntimeError,OSError,TimeoutError)}


class TrafficStartFailure(Exception):
    def __init__(self,stage,cause):
        super().__init__('Traffic start failed')
        self.diagnostic=diagnose(cause,stage)


def diagnose(error,stage='traffic_start'):
    if type(error) is TrafficStartFailure:
        return error.diagnostic
    stage=stage if stage in TRAFFIC_STAGES else 'traffic_start'
    chain=[];seen=set()
    for _ in range(4):
        if error is None or id(error) in seen:break
        seen.add(id(error))
        code=getattr(error,'code',None) if type(error) in TYPES else None
        chain.append(dict(type=TYPES.get(type(error),'UnknownError'),code=code if isinstance(code,str) and code in CODES else 'unclassified'))
        error=error.__cause__ if error.__cause__ is not None else error.__context__
    return dict(schema='cityverse.traffic-start-failure/v1',stage=stage,causes=chain)


async def run_stage(stage,fn,*args,**kwargs):
    from backend.onprem.intents.application.execution import invoke
    try:
        return await invoke(fn,*args,**kwargs)
    except TrafficStartFailure:
        raise
    except Exception as exc:
        raise TrafficStartFailure(stage,exc) from exc









