"""Compatibility imports for the former shared HTTP helper module."""

from backend.onprem.api.common.errors import (
    application_error_handler,
    attachment_definition_error_handler,
    json_error,
)
from backend.onprem.api.common.request import request_session_id

__all__ = (
    "application_error_handler",
    "attachment_definition_error_handler",
    "json_error",
    "request_session_id",
)
