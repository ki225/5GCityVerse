"""Handle requests at the shared HTTP boundary."""
from backend.onprem.core.errors import ContractError


def _size_error():
    return ContractError('Request exceeds transport size limit')


async def bounded_request_body(request, *, max_bytes=65536, size_error=_size_error, buffered=False):
    if buffered:
        content = await request.body()
        if len(content) > max_bytes:
            raise size_error()
        return content
    content = bytearray()
    async for chunk in request.stream():
        content.extend(chunk)
        if len(content) > max_bytes:
            raise size_error()
    return bytes(content)


def required_id(value, name):
    from backend.onprem.core.errors import ApplicationError
    if not isinstance(value, str) or not value.strip():
        raise ApplicationError(400, 'INVALID_REQUEST', f'A single nonempty {name} is required')
    return value


def query_id(request, name):
    values = request.query_params.getlist(name)
    return required_id(values[0] if len(values) == 1 else None, name)


async def command_body(request, *, max_bytes=65536, workspace_demands=False):
    from backend.onprem.core.errors import ApplicationError
    from backend.onprem.domain.intents.city_resolution import decode_city_demand_json
    try:
        value = decode_city_demand_json(await bounded_request_body(request, max_bytes=max_bytes),
                                        workspace_demands=workspace_demands)
        if not isinstance(value, dict):
            raise ValueError
        return value
    except (ValueError, UnicodeError):
        raise ApplicationError(400, 'INVALID_REQUEST', 'A bounded JSON object is required') from None


from starlette.responses import JSONResponse


def json_error(status, error, detail):
    return JSONResponse({"error": error, "detail": detail}, status_code=status)


async def application_error_handler(_request, error):
    if getattr(error, 'limits', None) is not None:
        return JSONResponse({'error': error.code, 'detail': error.detail, 'limits': error.limits}, status_code=error.status)
    return json_error(error.status, error.code, error.detail)


async def attachment_definition_error_handler(_request, error):
    return json_error(400, error.code, error.detail)


def domain_error_handler(status, code, detail):
    async def handler(_request, _error):
        return json_error(status, code, detail)
    return handler


def domain_error_handlers():
    """One handler per errors.HTTP_STATUS entry (Starlette matches by exception MRO)."""
    from backend.onprem.core.errors import HTTP_STATUS
    return {error: domain_error_handler(*row) for error, row in HTTP_STATUS.items()}
