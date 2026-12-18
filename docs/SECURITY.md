# WorkloadPilot — Security Model

- **Separate ServiceAccounts:**
  - `workloadpilot-operator` — least-privilege ClusterRole (`batchworkflows`, `batchworkflows/status`, `batchworkflows/finalizers`, `jobs`, `pods` read-only, `events`, Kopf peerings, `coordination.k8s.io/leases`). No `secrets`, no `*` wildcards.
  - `workloadpilot-api` — scoped to `batchworkflows` CRUD, `jobs` read, `pods`/`events` read (defined in Helm chart `templates/api-rbac.yaml`).
  - `workloadpilot-job-runner` — `automountServiceAccountToken: false`.
- **Pod Security:** `runAsNonRoot: true`, UID/GID `10001`, `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]`, `seccompProfile.type: RuntimeDefault`.
- **Secret Redaction:** `sanitize_message()` redacts PEM private keys, `Bearer`/`Basic` headers, URL userinfo passwords, inline key/value secret assignments, and AWS `AKIA...` keys across logs, status messages, API errors, and Kubernetes Events.
- **API Authorization:** Constant-time Bearer token comparison (`hmac.compare_digest`), RBAC roles (`viewer`, `operator`, `admin`), fail-closed `can_access_namespace()` (empty namespace set denies access), explicit CORS methods/headers.
- **NetworkPolicy:** Restricts operator ingress to `8080`/`9090` and egress to DNS (`53`) and Kubernetes API (`443`/`6443`).
