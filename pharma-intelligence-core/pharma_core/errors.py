"""Domain exceptions and HTTP/PostgreSQL error mapping shared by REST and MCP adapters."""

from __future__ import annotations

from pydantic import ValidationError as PydanticValidationError


class AppError(Exception):
    """Base application error carrying a safe status code and public message."""

    def __init__(self, http_status: int, error_code: str, public_message: str) -> None:
        super().__init__(public_message)
        self.http_status = http_status
        self.error_code = error_code
        self.public_message = public_message


class UnauthenticatedError(AppError):
    def __init__(self, message: str = "Authentication required.") -> None:
        super().__init__(401, "unauthenticated", message)


class PermissionDeniedError(AppError):
    def __init__(self, message: str = "Insufficient permissions for this operation.") -> None:
        super().__init__(403, "permission_denied", message)


class ValidationError(AppError):
    def __init__(self, message: str) -> None:
        super().__init__(400, "invalid_argument", message)


class NotFoundError(AppError):
    def __init__(self, message: str) -> None:
        super().__init__(404, "not_found", message)


class RateLimitExceededError(AppError):
    def __init__(
        self,
        message: str = "Rate limit exceeded; please retry shortly.",
        *,
        retry_after_sec: int = 1,
    ) -> None:
        super().__init__(429, "rate_limit_exceeded", message)
        self.retry_after_sec = max(1, int(retry_after_sec))


class ServiceUnavailableError(AppError):
    def __init__(self, message: str = "Service temporarily unavailable.") -> None:
        super().__init__(503, "service_unavailable", message)


class GatewayTimeoutError(AppError):
    def __init__(self, message: str = "Request timeout exceeded.") -> None:
        super().__init__(504, "deadline_exceeded", message)


_PG_UNAVAILABLE_SQLSTATES = {"57P01", "57P02", "57P03", "53300"}


def format_pydantic_error(exc: PydanticValidationError) -> str:
    parts = []
    for err in exc.errors():
        loc = ".".join(str(p) for p in err.get("loc", ())) or "request"
        parts.append(f"{loc}: {err.get('msg', 'invalid')}")
    return "; ".join(parts)


def map_exception_to_http(exc: Exception) -> tuple[int, str, str, dict[str, str]]:
    """Translate domain, validation, or psycopg errors into safe HTTP status and payload details."""
    if isinstance(exc, RateLimitExceededError):
        return (
            exc.http_status,
            exc.error_code,
            exc.public_message,
            {"Retry-After": str(exc.retry_after_sec)},
        )
    if isinstance(exc, AppError):
        return exc.http_status, exc.error_code, exc.public_message, {}
    if isinstance(exc, PydanticValidationError):
        return 400, "invalid_argument", format_pydantic_error(exc), {}
    if isinstance(exc, TimeoutError):
        return 504, "deadline_exceeded", "Request timed out.", {}

    sqlstate = str(getattr(exc, "sqlstate", "") or "")
    if sqlstate == "57014":
        return 504, "deadline_exceeded", "Database query timed out.", {}
    if sqlstate == "22P02":
        return 400, "invalid_argument", "Invalid input format.", {}
    if sqlstate in _PG_UNAVAILABLE_SQLSTATES or sqlstate.startswith("08"):
        return 503, "service_unavailable", "Database unavailable.", {}

    exc_name = type(exc).__name__
    if "OperationalError" in exc_name or "PoolTimeout" in exc_name or isinstance(exc, OSError):
        return 503, "service_unavailable", "Database unavailable.", {}

    return 500, "internal_error", "Internal server error.", {}
