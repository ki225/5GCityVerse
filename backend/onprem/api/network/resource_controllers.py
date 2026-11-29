"""Standalone local resource controllers and rejection diagnostics."""
from __future__ import annotations

import os
import time

def _registry_rejection_diagnostic(error, *, reported_at):
    """Finite source locations only; never an exception message or native body."""
    def origin(value):
        sites=[];backend=None;trace=value.__traceback__
        while trace is not None:
            code=trace.tb_frame.f_code
            site=dict(file=os.path.basename(code.co_filename)[:100],function=code.co_name[:100],line=trace.tb_lineno)
            sites.append(site)
            if str(trace.tb_frame.f_globals.get('__name__','')).startswith('backend.'):
                backend=site
            trace=trace.tb_next
        bounded=[]
        for site in ([backend] if backend is not None else [])+sites[-2:]:
            if site not in bounded:bounded.append(site)
        names={'ActuationBlocked','HTTPError','URLError','TimeoutExpired','TimeoutError','OSError',
            'ValueError','JSONDecodeError','KeyError','TypeError','OperationalError'}
        name=type(value).__name__
        status=getattr(value,'code',None)
        os_errno=getattr(value,'errno',None)
        return dict(exception_class=name if name in names else 'UnexpectedError',source_sites=bounded,
            http_status=status if type(status) is int and 100<=status<=599 else None,
            os_errno=os_errno if type(os_errno) is int and -4096<=os_errno<=65535 else None)
    result=dict(schema='cityverse.upf-registry-rejection/v1',code='native_state_or_precondition_unavailable',
        reported_at=reported_at, # Log wallclock only; never native observation/freshness authority.
        **origin(error),origin_chain=[])
    seen={id(error)};cause=error.__cause__ or error.__context__
    while cause is not None and id(cause) not in seen and len(result['origin_chain'])<3:
        seen.add(id(cause));result['origin_chain'].append(origin(cause));cause=cause.__cause__ or cause.__context__
    return result

"""Standalone local resource controller ASGI composition."""
import json
import logging
from backend.onprem.runtime.resources.application_readback import _name
from backend.onprem.orchestration.composition.resource_providers import configured_application_controller_adapter
from backend.onprem.domain.intents.action_contracts import _upf_name

from backend.onprem.orchestration.composition.resource_providers import configured_resource_controller_adapter

def create_application_controller_app(controller):
    from backend.onprem.api.network.resource_listener import create_resource_controller_app
    target = {'target_id'}
    authority = target | {'owner_id', 'operation_id', 'expected_version'}
    stream = target | {'expected_uid', 'direction', 'budget_seconds'}
    routes = {
        'applications/read': ('poll_readback', target),
        'applications/endpoint-read': ('endpoint', target),
        'applications/deploy': ('deploy', authority | {'template_id', 'node_id'}),
        'applications/drain': ('drain', authority),
        'applications/remove': ('remove', authority),
        'applications/restore': ('restore', authority | {'before'}),
        'applications/stream-probe': ('stream_probe', stream),
        'applications/stream-read': ('stream_read', stream | {'cookie', 'cursor'}),
    }
    return create_resource_controller_app(controller, subsystem='applications', routes=routes,
        target_name=_name, pending_routes={'applications/read'})


def create_upf_controller_app(controller):
    """HTTP server for FixedOriginUpfControlApi; no server starts on import."""
    from backend.onprem.api.network.resource_listener import create_resource_controller_app
    target = {'target_id'}
    authority = target | {'owner_id', 'operation_id', 'expected_version'}
    routes = {
        'upf/registry': ('current_registry', set()),
        'upf/calibration-read': ('calibration_readback', target),
        'upf/read': ('poll_readback', target),
        'upf/deploy': ('enqueue_deploy', authority | {'template_id', 'node_id'}, {'facility_id'}),
        'upf/smf': ('configure_smf', authority | {'accepting'}),
        'upf/prepare-drain': ('prepare_drain', authority),
        'upf/assign': ('assign', authority | {'session_keys', 'mode'}, {'pending_admissions'}),
        'upf/remove': ('remove', authority),
        'upf/restore': ('restore', authority | {'before'}),
    }
    def rejection(route, error):
        if route == 'upf/registry':
            try:
                logging.getLogger(__name__).warning('UPF registry original rejection %s',
                    json.dumps(_registry_rejection_diagnostic(error, reported_at=time.time()), sort_keys=True, allow_nan=False))
            except Exception:
                pass  # Diagnostics cannot alter the original fail-closed response.
    return create_resource_controller_app(controller, subsystem='upf', routes=routes,
        target_name=_upf_name, rejection_handler=rejection)


def configured_application_controller():
    return create_application_controller_app(configured_application_controller_adapter())


def configured_resource_controller():
    return create_upf_controller_app(configured_resource_controller_adapter())
