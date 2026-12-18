# WorkloadPilot — Demo Script

1. **Install CRD, RBAC, and Operator (requires Docker, `kubectl`, `kind`):**
   ```bash
   kind create cluster --name workloadpilot
   kubectl apply -k deploy/kustomize/base
   kubectl wait --for=condition=available deployment/workloadpilot-operator -n workloadpilot-system --timeout=120s
   ```
2. **Apply an example workflow:**
   ```bash
   kubectl apply -f examples/parallel-workflow.yaml
   kubectl get batchworkflows -w
   kubectl get jobs -l app.kubernetes.io/managed-by=workloadpilot
   ```
3. **Run FastAPI backend locally:**
   ```bash
   python -m workloadpilot.api.main
   ```
4. **Run React Dashboard:**
   ```bash
   cd web && npm install && npm run dev
   ```
5. **Walk through features:** Overview metrics → Workflows list → Create Wizard (with dependency editor + Approval Gate) → DAG Viewer → Scheduler Explanations → Failure Replay Timeline → Suspend/Resume/Approve/Delete.
