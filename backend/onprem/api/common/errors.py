"""JSON error responses and application exception handlers."""

from starlette.responses import JSONResponse


def json_error(status, error, detail):
    return JSONResponse({"error": error, "detail": detail}, status_code=status)


async def application_error_handler(_request, error):
    if getattr(error, 'limits', None) is not None:
        return JSONResponse({'error': error.code, 'detail': error.detail, 'limits': error.limits}, status_code=error.status)
    return json_error(error.status, error.code, error.detail)


async def attachment_definition_error_handler(_request, error):
    return json_error(400, error.code, error.detail)
