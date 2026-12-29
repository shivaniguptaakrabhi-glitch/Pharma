"""Re-exports domain exceptions and error mappers from pharma_core."""

from pharma_core.errors import (
    AppError,
    GatewayTimeoutError,
    NotFoundError,
    PermissionDeniedError,
    RateLimitExceededError,
    ServiceUnavailableError,
    UnauthenticatedError,
    ValidationError,
    format_pydantic_error,
    map_exception_to_http,
)

__all__ = [
    "AppError",
    "GatewayTimeoutError",
    "NotFoundError",
    "PermissionDeniedError",
    "RateLimitExceededError",
    "ServiceUnavailableError",
    "UnauthenticatedError",
    "ValidationError",
    "format_pydantic_error",
    "map_exception_to_http",
]
