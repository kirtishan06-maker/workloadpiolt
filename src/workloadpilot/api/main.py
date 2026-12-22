"""FastAPI application factory, middleware, exception handlers, and ASGI entrypoint."""

from __future__ import annotations

import time
import uuid
from collections.abc import Awaitable, Callable
from typing import Any

import uvicorn
from fastapi import FastAPI, HTTPException, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response
from prometheus_client import Counter, Histogram

from workloadpilot.api.authz import AuthConfig, make_auth_dependency
from workloadpilot.api.routes import build_api_router
from workloadpilot.api.schemas import ErrorDetail, ErrorResponse
from workloadpilot.api.services import ApiWorkflowValidationError, WorkflowApiService
from workloadpilot.config import WorkloadPilotSettings, get_settings
from workloadpilot.domain import DomainValidationError
from workloadpilot.kubernetes import (
    KubernetesAdapterError,
    KubernetesConflictError,
    KubernetesNotFoundError,
    KubernetesPermissionError,
    KubernetesRateLimitError,
    KubernetesValidationError,
    OfficialKubernetesAdapter,
    SecurityPolicyError,
    WorkflowControlClientPort,
    WorkloadSecurityPolicy,
    load_kubernetes_api_client,
)
from workloadpilot.observability.logging import (
    configure_logging,
    get_logger,
    log_context,
    sanitize_message,
)
from workloadpilot.observability.metrics import OperatorMetrics

logger = get_logger("api.main")


def _request_id(request: Request) -> str:
    return str(getattr(request.state, "request_id", "")) or str(uuid.uuid4())


def _error_json(
    *,
    status_code: int,
    code: str,
    message: str,
    request: Request,
    details: list[ErrorDetail] | None = None,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    body = ErrorResponse(
        code=code,
        message=sanitize_message(message),
        request_id=_request_id(request),
        details=details or [],
    )
    return JSONResponse(
        status_code=status_code,
        content=body.model_dump(mode="json"),
        headers=headers,
    )


def _register_exception_handlers(app: FastAPI, metrics: OperatorMetrics) -> None:
    @app.exception_handler(SecurityPolicyError)
    async def _handle_security_error(
        request: Request,
        exc: SecurityPolicyError,
    ) -> JSONResponse:
        for violation in exc.audit_result.errors:
            metrics.record_security_rejection(code=violation.code)

        details = [
            ErrorDetail(
                code=violation.code,
                message=sanitize_message(violation.message),
                field=violation.field_path,
            )
            for violation in exc.audit_result.errors
        ]

        return _error_json(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            code="SECURITY_POLICY_REJECTED",
            message=str(exc),
            request=request,
            details=details,
        )

    @app.exception_handler(ApiWorkflowValidationError)
    async def _handle_api_validation_error(
        request: Request,
        exc: ApiWorkflowValidationError,
    ) -> JSONResponse:
        return _error_json(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            code=exc.code,
            message=str(exc),
            request=request,
        )

    @app.exception_handler(DomainValidationError)
    async def _handle_domain_error(
        request: Request,
        exc: DomainValidationError,
    ) -> JSONResponse:
        return _error_json(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            code=exc.code,
            message=str(exc),
            request=request,
        )

    @app.exception_handler(RequestValidationError)
    async def _handle_request_validation(
        request: Request,
        exc: RequestValidationError,
    ) -> JSONResponse:
        details = [
            ErrorDetail(
                code="INVALID_FIELD",
                message=sanitize_message(str(error.get("msg", "Invalid value"))),
                field=".".join(str(part) for part in error.get("loc", ())),
            )
            for error in exc.errors()
        ]

        return _error_json(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            code="REQUEST_VALIDATION_FAILED",
            message="Request validation failed",
            request=request,
            details=details,
        )

    @app.exception_handler(KubernetesNotFoundError)
    async def _handle_not_found(
        request: Request,
        exc: KubernetesNotFoundError,
    ) -> JSONResponse:
        return _error_json(
            status_code=status.HTTP_404_NOT_FOUND,
            code=exc.code,
            message=str(exc),
            request=request,
        )

    @app.exception_handler(KubernetesConflictError)
    async def _handle_conflict(
        request: Request,
        exc: KubernetesConflictError,
    ) -> JSONResponse:
        return _error_json(
            status_code=status.HTTP_409_CONFLICT,
            code=exc.code,
            message=str(exc),
            request=request,
        )

    @app.exception_handler(KubernetesPermissionError)
    async def _handle_k8s_permission(
        request: Request,
        exc: KubernetesPermissionError,
    ) -> JSONResponse:
        return _error_json(
            status_code=status.HTTP_403_FORBIDDEN,
            code=exc.code,
            message=str(exc),
            request=request,
        )

    @app.exception_handler(KubernetesValidationError)
    async def _handle_k8s_validation(
        request: Request,
        exc: KubernetesValidationError,
    ) -> JSONResponse:
        return _error_json(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            code=exc.code,
            message=str(exc),
            request=request,
        )

    @app.exception_handler(KubernetesRateLimitError)
    async def _handle_rate_limit(
        request: Request,
        exc: KubernetesRateLimitError,
    ) -> JSONResponse:
        headers: dict[str, str] = {}

        if exc.retry_after_seconds is not None:
            headers["Retry-After"] = str(int(max(1.0, exc.retry_after_seconds)))

        return _error_json(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            code=exc.code,
            message=str(exc),
            request=request,
            headers=headers or None,
        )

    @app.exception_handler(KubernetesAdapterError)
    async def _handle_k8s_error(
        request: Request,
        exc: KubernetesAdapterError,
    ) -> JSONResponse:
        http_status = (
            status.HTTP_503_SERVICE_UNAVAILABLE if exc.retryable else status.HTTP_502_BAD_GATEWAY
        )

        return _error_json(
            status_code=http_status,
            code=exc.code,
            message=str(exc),
            request=request,
        )

    @app.exception_handler(HTTPException)
    async def _handle_http_exception(
        request: Request,
        exc: HTTPException,
    ) -> JSONResponse:
        headers = (
            {str(key): str(value) for key, value in exc.headers.items()} if exc.headers else None
        )

        return _error_json(
            status_code=exc.status_code,
            code=f"HTTP_{exc.status_code}",
            message=str(exc.detail),
            request=request,
            headers=headers,
        )


def create_app(
    *,
    settings: WorkloadPilotSettings | None = None,
    k8s_client: WorkflowControlClientPort | None = None,
    auth_config: AuthConfig | None = None,
    security_policy: WorkloadSecurityPolicy | None = None,
    metrics: OperatorMetrics | None = None,
) -> FastAPI:
    """Build and configure the WorkloadPilot FastAPI application."""
    resolved_settings = settings if settings is not None else get_settings()

    configure_logging(
        level=resolved_settings.observability.log_level,
        log_format=resolved_settings.observability.log_format,
    )

    resolved_metrics = metrics if metrics is not None else OperatorMetrics()
    resolved_auth = auth_config if auth_config is not None else AuthConfig()

    api_requests_total = Counter(
        "workloadpilot_api_requests_total",
        "Total HTTP requests served by the WorkloadPilot FastAPI backend.",
        labelnames=("method", "path", "status"),
        registry=resolved_metrics.registry,
    )

    api_request_duration = Histogram(
        "workloadpilot_api_request_duration_seconds",
        "HTTP request latency in seconds for the WorkloadPilot FastAPI backend.",
        labelnames=("method", "path"),
        registry=resolved_metrics.registry,
    )

    if k8s_client is not None:
        resolved_client = k8s_client
    else:
        api_client = load_kubernetes_api_client(
            in_cluster=resolved_settings.in_cluster,
            kubeconfig_path=resolved_settings.kubeconfig_path,
        )

        resolved_client = OfficialKubernetesAdapter(
            api_client=api_client,
            on_retry=lambda operation, reason, _attempt, _delay: resolved_metrics.record_api_retry(
                operation=operation,
                reason=reason,
            ),
        )

    service = WorkflowApiService(
        resolved_client,
        security_policy=security_policy,
    )
    auth_dependency = make_auth_dependency(resolved_auth)

    app = FastAPI(
        title="WorkloadPilot API",
        description=(
            "Python-first, Kubernetes-native batch workflow orchestration API. "
            "Reads live cluster state directly from BatchWorkflow custom resources, Jobs, "
            "Pods, and Events without shadow databases."
        ),
        version="0.1.0",
        openapi_tags=[
            {
                "name": "Health",
                "description": "Liveness and Kubernetes API readiness checks.",
            },
            {
                "name": "Observability",
                "description": "Prometheus metrics exposition.",
            },
            {
                "name": "Overview",
                "description": "Aggregate workflow and stage statistics.",
            },
            {
                "name": "Workflows",
                "description": "BatchWorkflow CRUD and DAG topology.",
            },
            {
                "name": "Stages",
                "description": "Per-stage specification and observed status.",
            },
            {
                "name": "Execution",
                "description": "Attempt and Kubernetes Event history.",
            },
            {
                "name": "Lifecycle",
                "description": "Suspend, resume, and delete operations.",
            },
        ],
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=resolved_settings.api.cors_origins,
        allow_credentials=True,
        allow_methods=["GET", "POST", "DELETE", "OPTIONS"],
        allow_headers=["Authorization", "Content-Type", "X-Request-ID"],
    )

    @app.middleware("http")
    async def _observability_middleware(
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        raw_req_id = request.headers.get("X-Request-ID", "")
        req_id = raw_req_id.strip()[:128] if raw_req_id.strip() else str(uuid.uuid4())

        request.state.request_id = req_id
        started = time.monotonic()

        with log_context(
            request_id=req_id,
            method=request.method,
            path=request.url.path,
        ):
            response = await call_next(request)

        duration = max(0.0, time.monotonic() - started)
        response.headers["X-Request-ID"] = req_id

        route = request.scope.get("route")
        metric_path = getattr(route, "path", None) or "unmatched"

        api_requests_total.labels(
            method=request.method,
            path=str(metric_path),
            status=str(response.status_code),
        ).inc()

        api_request_duration.labels(
            method=request.method,
            path=str(metric_path),
        ).observe(duration)

        logger.info(
            "HTTP request completed",
            extra={
                "status_code": response.status_code,
                "duration_ms": round(duration * 1000, 2),
            },
        )

        return response

    _register_exception_handlers(app, resolved_metrics)

    router = build_api_router(
        service=service,
        auth_dependency=auth_dependency,
        api_settings=resolved_settings.api,
        metrics=resolved_metrics,
    )

    app.include_router(router)
    app.state.service = service
    app.state.metrics = resolved_metrics

    return app


def main() -> None:
    """CLI entrypoint for launching the WorkloadPilot FastAPI server with uvicorn."""
    settings = get_settings()

    uvicorn.run(
        create_app(settings=settings),
        host=settings.api.host,
        port=settings.api.port,
    )


def __getattr__(name: str) -> Any:
    if name == "app":
        return create_app()

    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


if __name__ == "__main__":
    main()


__all__ = ["create_app", "main"]