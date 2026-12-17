# M03 — Domain Validation, Policy Inheritance & Resource Normalization

## 1. Purpose

M03 completes the Kubernetes-independent domain validation layer on top of the M02 `BatchWorkflow` models (`src/workloadpilot/domain/`). While M02 established model-level structural parsing and CRD parity, M03 adds:

1. **Hardened YAML Ingestion** (`parse_workflow_yaml_dict`)
2. **Resource-Specific Kubernetes Naming Rules** (`validate_dns_subdomain`, `validate_k8s_label_key`, `validate_k8s_label_value`, `validate_k8s_annotation_key`, `format_job_name`)
3. **Exact Integer Resource Normalization** (`normalize_resource_quantities`, `normalize_stage_resources`)
4. **Explicit Policy Inheritance with Bounded Defaults** (`src/workloadpilot/domain/policies.py`)
5. **Structured Multi-Issue Workflow Validation** (`src/workloadpilot/domain/validator.py`)

---

## 2. Architecture: Model-Level vs. Comprehensive Domain Validation

M03 preserves a clean, non-duplicating separation:

- **Model-level structural validation (`models.py`)**: Enforces CRD-aligned types, field bounds, `extra="forbid"`, and immediate structural invariants when constructing `BatchWorkflow` via `model_validate()` or `from_yaml()`.
- **Comprehensive domain validation (`validator.py`)**:
  - `validate_workflow_yaml(raw_yaml)` parses YAML safely, maps any YAML or Pydantic `ValidationError` findings into `ValidationIssue` records, and never leaks uncaught parse exceptions.
  - `validate_workflow_dict(data)` runs `BatchWorkflow.model_validate(data)` once and converts all Pydantic field errors into `ValidationIssue` items before running domain checks.
  - `validate_workflow(workflow)` collects **all independent errors and warnings** across Kubernetes metadata, container execution hygiene, and worst-case generated Job names.
  - `validate_workflow_or_raise(workflow)` raises `WorkflowValidationError(result)` if `result.valid` is `False`.

### `ValidationResult` Semantics
- `valid == True` when `errors == []` — **warnings never make `valid=False`**.
- `valid == False` when one or more `ValidationSeverity.ERROR` issues are present.
- Every `ValidationIssue` carries a stable `code`, `severity` (`error` | `warning`), `field_path`, and human-readable `message`.

---

## 3. Hardened YAML Parsing (`parse_workflow_yaml_dict`)

`BatchWorkflow.from_yaml()` and `validate_workflow_yaml()` share `_DuplicateKeySafeLoader` (a `yaml.SafeLoader` subclass):

- Rejects duplicate keys at any mapping depth (`YAML_DUPLICATE_KEY`).
- Rejects multi-document YAML streams (`YAML_MULTI_DOCUMENT`).
- Rejects empty / whitespace-only / comment-only inputs (`YAML_EMPTY`).
- Rejects non-string inputs (`YAML_INVALID_TYPE`) and non-mapping roots (`YAML_ROOT_NOT_MAPPING`).
- Rejects malformed YAML syntax or unsafe tags (`YAML_SYNTAX_ERROR`).

---

## 4. Kubernetes Naming Rules (Per Resource Type)

M03 avoids applying one generic 63-character limit everywhere:

| Resource / Field | Rule | Max Length |
|---|---|---|
| `BatchWorkflow.metadata.name` | DNS-1123 subdomain | **253** chars |
| `BatchWorkflow.metadata.namespace` | DNS-1123 label | **63** chars |
| `WorkflowStage.name` / `dependsOn` | DNS-1123 label | **63** chars |
| `metadata.labels` / `annotations` key | Optional 253-char DNS-1123 subdomain prefix + `/` + 1..63-char name segment | 253 + `/` + 63 |
| `metadata.labels` value | Empty or 1..63-char `[A-Za-z0-9_.-]` with alphanumeric ends | **63** chars |
| Generated Kubernetes `Job` (`<workflow>-<stage>-<maxAttempt>`) | DNS-1123 subdomain, capped at 63 chars because Kubernetes writes the Job name into Pod label `batch.kubernetes.io/job-name` | **63** chars |

`validate_workflow()` computes `max_attempt = 1 + effective_retry.max_retries` for each stage and validates the **actual worst-case generated Job name** via `format_job_name(workflow.metadata.name, stage.name, attempt=max_attempt)`.

### Intentional M02 Schema Refinement
- `WorkflowMetadata.name` was widened from `validate_dns_label` (63 chars) to `validate_dns_subdomain` (253 chars) to match Kubernetes CRD `ObjectMeta.name` rules, while generated Job names still enforce the 63-character Pod-label budget. All existing M02 examples and tests remain compatible.

---

## 5. Exact Resource Normalization

`parse_cpu_millicores()` and `parse_memory_bytes()` use `decimal.Decimal` and integer arithmetic (no IEEE-754 float arithmetic):
- `"0.1"` → `100` millicores, `"0.3"` → `300` millicores, `"1.5Gi"` → `1610612736` bytes.
- Rejects negative values, zero values, sub-millicore CPU precision (`"0.0005"`), and fractional byte counts (`"100.5"`).
- `normalize_stage_resources()` returns `NormalizedResources(requests, limits)` with canonical `cpu_millicores` and `memory_bytes`.

---

## 6. Explicit Policy Inheritance (`policies.py`)

Missing values never silently become unlimited retries or timeouts:

1. **Retry Policy (`resolve_effective_retry_policy`)**:
   - Stage `stage.retry_policy` (`PolicySource.STAGE`) → overrides
   - Workflow `spec.default_retry_policy` (`PolicySource.WORKFLOW`) → overrides
   - Documented bounded default `DEFAULT_RETRY_POLICY` (`max_retries=0`, `backoff_seconds=10`, `max_backoff_seconds=300`, `backoff_multiplier=2.0`, `jitter=True`) (`PolicySource.DEFAULT`).
   - Whole-object precedence matches Kubernetes CRD `openAPIV3Schema` defaulting behavior.
2. **Stage Timeout (`resolve_effective_stage_timeout`)**:
   - Stage `stage.timeout_seconds` → Workflow `spec.timeout_seconds` → `DEFAULT_STAGE_TIMEOUT_SECONDS` (`3600` seconds).
3. **Workflow Timeout (`resolve_effective_workflow_timeout`)**:
   - Workflow `spec.timeout_seconds` → `DEFAULT_WORKFLOW_TIMEOUT_SECONDS` (`14400` seconds).
4. **TTL After Finished (`resolve_effective_ttl_seconds`)**:
   - Workflow `spec.ttl_seconds_after_finished` → `DEFAULT_TTL_SECONDS_AFTER_FINISHED` (`3600` seconds).

---

## 7. Validation Codes Reference

| Code | Severity | Meaning |
|---|---|---|
| `YAML_EMPTY`, `YAML_SYNTAX_ERROR`, `YAML_DUPLICATE_KEY`, `YAML_MULTI_DOCUMENT`, `YAML_ROOT_NOT_MAPPING`, `YAML_INVALID_TYPE` | `error` | YAML ingestion failure |
| `SCHEMA_*` | `error` | Pydantic structural validation failure mapped from `ValidationError` |
| `INVALID_LABEL_KEY`, `INVALID_LABEL_VALUE`, `INVALID_ANNOTATION_KEY` | `error` | Invalid Kubernetes label or annotation syntax |
| `EMPTY_COMMAND_ITEM` | `error` | Stage `command` contains an empty/blank entry |
| `RELATIVE_WORKING_DIR` | `error` | Stage `workingDir` does not start with `/` |
| `JOB_NAME_TOO_LONG`, `INVALID_JOB_NAME` | `error` | Generated Job name (including max attempt suffix) violates Kubernetes limits |
| `WORKFLOW_SUSPENDED` | `warning` | `spec.suspend` is `true` |
| `MISSING_WORKFLOW_TIMEOUT` | `warning` | `spec.timeoutSeconds` omitted; bounded default applies |
| `MISSING_STAGE_RESOURCES` | `warning` | Stage omits CPU/memory requests and limits |
| `UNPINNED_IMAGE_TAG` | `warning` | Stage image uses `:latest` or omits an explicit tag/digest |

---

## 8. Deferred to M04 (Out of Scope for M03)

- Graph adjacency structures (`dag.py`)
- Cycle detection (`A -> B -> A`)
- Kahn's topological sorting (`O(V + E)`)
- Ready-stage scheduling calculations
