# WorkloadPilot M09 — Security & Observability

## Overview

M09 completes the WorkloadPilot security hardening and observability layer on top of M00–M08 without adding external dependencies or breaking existing APIs.

Note: `docs/FEATURE-ROADMAP.md` is not present in this repository; M09 scope follows the master blueprint and `docs/IMPLEMENTATION_STATUS.md`.

## Implemented Features

### 1. Workload, Job, Workflow & RBAC Security Auditing (`src/workloadpilot/kubernetes/security.py`)
- `WorkloadSecurityPolicy` defines enforceable security invariants (non-root execution, no privilege escalation, no privileged containers, read-only root filesystem, dropped `ALL` capability, allowed seccomp profiles, no `hostNetwork`/`hostPID`/`hostIPC`/`hostPort`/`hostPath`, disabled `automountServiceAccountToken`, required CPU/memory limits, optional resource caps, plaintext secret env rejection, allowed registries, and `:latest` tag handling).
- `audit_job_security(job, policy=...)` and `assert_job_secure(job, policy=...)` validate generated or existing `V1Job` objects and raise `SecurityPolicyError` when policy errors occur.
- `audit_workflow_security(workflow, policy=...)` validates workflow specs before Job construction.
- `audit_rbac_rules(rules)` flags wildcard `*` apiGroups/resources/verbs, `secrets`, `pods/exec`, `clusterroles`, `clusterrolebindings`, `bind`, `escalate`, and `impersonate`.

### 2. Enhanced Secret Redaction (`src/workloadpilot/observability/logging.py`)
- Extended `sanitize_message()` to redact:
  - PEM private key blocks
  - `Bearer <token>` and `Basic <base64>` authorization headers
  - URL userinfo passwords (`scheme://user:pass@host`)
  - Inline `password=`, `passwd=`, `secret=`, `token=`, `api_key=`, `access_token=`, `client_secret=` assignments
  - AWS access key IDs (`AKIA...`)

### 3. Sanitized Kubernetes Event Recording (`src/workloadpilot/observability/events.py`)
- `build_event_record()` sanitizes secrets and truncates `reason` (`<= 128` chars) and `message` (`<= 1024` chars) to Kubernetes Event limits while preserving `involvedObject` metadata, `reportingComponent`, and `reportingInstance`.
- `EventRecorder` wraps an abstract `EventSink` and increments `workloadpilot_events_emitted_total`.
- Wired into `src/workloadpilot/operator/handlers.py` via `_KopfEventSink`.

### 4. Prometheus Metrics & HTTP Metrics Server (`src/workloadpilot/observability/metrics.py`)
- Added:
  - `workloadpilot_reconcile_duration_seconds` (Histogram)
  - `workloadpilot_security_rejections_total{code}` (Counter)
  - `workloadpilot_events_emitted_total{type,reason}` (Counter)
- Added `start_metrics_server()` and `MetricsServerHandle` using stdlib `wsgiref` + `prometheus_client.make_wsgi_app()` (zero new dependencies) with clean shutdown wired in `app.py` and `handlers.py`.

### 5. NetworkPolicy & Metrics Service (`config/rbac/networkpolicy.yaml`, `config/operator/service.yaml`, `config/operator/deployment.yaml`)
- Added `NetworkPolicy` restricting operator ingress to probe (`8080`) and metrics (`9090`) ports and egress to DNS (`53`) and Kubernetes API (`443`/`6443`).
- Added `ClusterIP` `Service` exposing `probes` (`8080`) and `metrics` (`9090`).
- Exposed container port `metrics` (`9090`) and `WORKLOADPILOT_OBS_METRICS_*` ConfigMap entries in `config/operator/deployment.yaml`.

## Verification Prerequisites
Per request, tests, lint, formatting, mypy, and Git operations were **not** executed during this turn. Run:

```powershell
.\.venv\Scripts\pytest.exe --cov=workloadpilot --cov-report=term-missing
.\.venv\Scripts\ruff.exe check .
.\.venv\Scripts\ruff.exe format --check .
.\.venv\Scripts\mypy.exe src tests
```

Live cluster validation (`NetworkPolicy`, RBAC, PodSecurity admission, Prometheus scraping) requires Docker, `kubectl`, and `kind`.
