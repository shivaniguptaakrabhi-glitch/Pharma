"""Re-exports authentication and RBAC primitives from pharma_core."""

from pharma_core.security import AuthPrincipal, ROLE_RANK, authenticate_headers, authorize_principal

__all__ = [
    "AuthPrincipal",
    "ROLE_RANK",
    "authenticate_headers",
    "authorize_principal",
]
