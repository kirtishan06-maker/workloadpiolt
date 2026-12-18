"""FastAPI backend package with lazy public exports."""

from importlib import import_module
from typing import Any

_EXPORTS: dict[str, tuple[str, str]] = {
    "AuthConfig": ("authz", "AuthConfig"),
    "Permission": ("authz", "Permission"),
    "Principal": ("authz", "Principal"),
    "Role": ("authz", "Role"),
    "TokenRecord": ("authz", "TokenRecord"),
    "create_app": ("main", "create_app"),
    "main": ("main", "main"),
    "build_api_router": ("routes", "build_api_router"),
    "ApiWorkflowValidationError": ("services", "ApiWorkflowValidationError"),
    "WorkflowApiService": ("services", "WorkflowApiService"),
}

__all__ = list(_EXPORTS)


def __getattr__(name: str) -> Any:
    if name not in _EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attribute_name = _EXPORTS[name]
    module = import_module(f".{module_name}", __name__)
    value = getattr(module, attribute_name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
