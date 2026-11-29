from backend.onprem.api.common.http_boundary import json_request_body
from starlette.responses import JSONResponse
from starlette.routing import Route
from backend.onprem.core.errors import ActuationBlocked


def create_resource_controller_app(controller, *, subsystem, routes, target_name,
                                   pending_routes=None, rejection_handler=None):
    """Share the bounded transport; each native controller declares its exact commands.

    A route specifies (method, required fields[, optional fields]). Pending routes
    only select the HTTP status; native ownership and CAS stay in the controller.
    """
    import asyncio
    from contextlib import asynccontextmanager
    from starlette.applications import Starlette

    @asynccontextmanager
    async def lifespan(_app):
        await asyncio.to_thread(controller.recover_pending)
        yield

    async def dispatch(request):
        route = request.path_params['route']
        try:
            value = await json_request_body(request)
            if route == 'capabilities':
                if value != {'subsystem': subsystem}:
                    raise ValueError()
                result = await asyncio.to_thread(controller.capabilities)
            else:
                spec = routes.get(route)
                if spec is None:
                    return JSONResponse({'error': 'not_found'}, status_code=404)
                method, required = spec[:2]
                optional = spec[2] if len(spec) == 3 else set()
                if not required <= value.keys() or value.keys() - required - optional:
                    raise ValueError()
                if 'before' in value and not isinstance(value['before'], dict):
                    raise ValueError()
                args = (target_name(value.pop('target_id')),) if 'target_id' in required else ()
                result = await asyncio.to_thread(getattr(controller, method), *args, **value)
                if hasattr(result, 'to_dict'):
                    result = result.to_dict()
            pending = (pending_routes is None or route in pending_routes) and result.get('readback_pending') is True
            return JSONResponse(result, status_code=202 if pending else 200, headers={'Cache-Control': 'no-store'})
        except ActuationBlocked as error:
            if rejection_handler is not None:
                rejection_handler(route, error)
            return JSONResponse({'error': 'native_state_or_precondition_unavailable'}, status_code=409)
        except (ValueError, TypeError, KeyError, UnicodeDecodeError, RecursionError):
            return JSONResponse({'error': 'invalid_request'}, status_code=400)

    return Starlette(routes=[Route('/cityverse-resource/v1/{route:path}', dispatch, methods=['POST'])], lifespan=lifespan)
