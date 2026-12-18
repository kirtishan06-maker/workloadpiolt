"""Unit tests for Kubernetes Job/Pod observers and workflow/stage status conversion."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

import pytest
from kubernetes import client

from workloadpilot.domain import (
    BatchWorkflow,
    RetryPolicy,
    StagePhase,
    StageStatus,
    WorkflowDAG,
    WorkflowMetadata,
    WorkflowPhase,
    WorkflowSpec,
    WorkflowStage,
)
from workloadpilot.kubernetes import (
    LABEL_ATTEMPT,
    LABEL_STAGE,
    ObservedJobState,
    PodTerminationObservation,
    apply_job_observation_to_stage_status,
    build_workflow_status,
    build_workflow_status_patch,
    initialize_workflow_status,
    observe_job,
    observe_pod_termination,
    parse_batch_workflow,
    parse_workflow_status,
    select_latest_pod_termination,
)
from workloadpilot.observability.logging import REDACTED_VALUE


def _sample_workflow() -> BatchWorkflow:
    return BatchWorkflow(
        metadata=WorkflowMetadata(
            name="demo-wf",
            namespace="default",
            generation=3,
        ),
        spec=WorkflowSpec(
            stages=[
                WorkflowStage(
                    name="extract",
                    image="python:3.12-slim",
                    retry_policy=RetryPolicy(max_retries=1, backoff_seconds=10, jitter=False),
                ),
                WorkflowStage(
                    name="load",
                    image="python:3.12-slim",
                    depends_on=["extract"],
                ),
            ]
        ),
    )


@pytest.mark.unit
def test_observe_job_conditions_counts_and_time_normalization() -> None:
    plus_two = timezone(timedelta(hours=2))
    start = datetime(2026, 12, 18, 12, 0, tzinfo=plus_two)
    end = datetime(2026, 12, 18, 12, 5, tzinfo=plus_two)

    succeeded_job = client.V1Job(
        metadata=client.V1ObjectMeta(
            name="demo-wf-extract-1",
            namespace="default",
            labels={LABEL_STAGE: "extract", LABEL_ATTEMPT: "1"},
        ),
        status=client.V1JobStatus(
            succeeded=1,
            start_time=start,
            completion_time=end,
            conditions=[
                client.V1JobCondition(
                    type="Complete",
                    status="True",
                    reason="JobCompleted",
                    message="Done with Bearer secret999",
                )
            ],
        ),
    )
    obs = observe_job(succeeded_job)
    assert obs.job_name == "demo-wf-extract-1"
    assert obs.stage_name == "extract"
    assert obs.attempt == 1
    assert obs.state == ObservedJobState.SUCCEEDED
    assert obs.start_time == datetime(2026, 12, 18, 10, 0, tzinfo=UTC)
    assert obs.completion_time == datetime(2026, 12, 18, 10, 5, tzinfo=UTC)
    assert obs.message == f"Done with Bearer {REDACTED_VALUE}"

    active_job = client.V1Job(
        metadata=client.V1ObjectMeta(
            name="demo-wf-extract-2",
            namespace="default",
            labels={LABEL_STAGE: "extract", LABEL_ATTEMPT: "invalid"},
        ),
        status=client.V1JobStatus(active=1),
    )
    obs_active = observe_job(active_job)
    assert obs_active.state == ObservedJobState.ACTIVE
    assert obs_active.attempt is None

    empty_job = client.V1Job(metadata=client.V1ObjectMeta(name="empty", namespace="default"))
    assert observe_job(empty_job).state == ObservedJobState.UNKNOWN


@pytest.mark.unit
def test_observe_job_failed_condition_and_count_fallback() -> None:
    cond_failed = client.V1Job(
        metadata=client.V1ObjectMeta(name="j1", namespace="default"),
        status=client.V1JobStatus(
            failed=1,
            conditions=[
                client.V1JobCondition(
                    type="Failed",
                    status="True",
                    reason="DeadlineExceeded",
                    message="Job exceeded deadline",
                )
            ],
        ),
    )
    assert observe_job(cond_failed).state == ObservedJobState.FAILED
    assert observe_job(cond_failed).reason == "DeadlineExceeded"

    count_failed = client.V1Job(
        metadata=client.V1ObjectMeta(name="j2", namespace="default"),
        status=client.V1JobStatus(failed=1, active=0),
    )
    assert observe_job(count_failed).state == ObservedJobState.FAILED


@pytest.mark.unit
def test_observe_pod_termination_variants_and_redaction() -> None:
    term_pod = client.V1Pod(
        metadata=client.V1ObjectMeta(name="pod-1"),
        status=client.V1PodStatus(
            container_statuses=[
                client.V1ContainerStatus(
                    name="stage",
                    image="alpine",
                    image_id="alpine:3",
                    ready=False,
                    restart_count=0,
                    state=client.V1ContainerState(
                        terminated=client.V1ContainerStateTerminated(
                            exit_code=137,
                            reason="OOMKilled",
                            message="Killed with Bearer tok123",
                        )
                    ),
                )
            ]
        ),
    )
    obs = observe_pod_termination(term_pod)
    assert obs.pod_name == "pod-1"
    assert obs.exit_code == 137
    assert obs.reason == "OOMKilled"
    assert obs.message == f"Killed with Bearer {REDACTED_VALUE}"

    waiting_pod = client.V1Pod(
        metadata=client.V1ObjectMeta(name="pod-2"),
        status=client.V1PodStatus(
            container_statuses=[
                client.V1ContainerStatus(
                    name="stage",
                    image="alpine",
                    image_id="alpine:3",
                    ready=False,
                    restart_count=0,
                    state=client.V1ContainerState(
                        waiting=client.V1ContainerStateWaiting(
                            reason="ImagePullBackOff",
                            message="Back-off pulling image",
                        )
                    ),
                )
            ]
        ),
    )
    assert observe_pod_termination(waiting_pod).reason == "ImagePullBackOff"

    evicted_pod = client.V1Pod(
        metadata=client.V1ObjectMeta(name="pod-3"),
        status=client.V1PodStatus(reason="Evicted", message="Ephemeral storage exceeded"),
    )
    evicted_obs = observe_pod_termination(evicted_pod)
    assert evicted_obs.reason == "Evicted"
    assert evicted_obs.exit_code is None

    init_failed_pod = client.V1Pod(
        metadata=client.V1ObjectMeta(name="pod-4"),
        status=client.V1PodStatus(
            init_container_statuses=[
                client.V1ContainerStatus(
                    name="init-cfg",
                    image="alpine",
                    image_id="alpine:3",
                    ready=False,
                    restart_count=0,
                    state=client.V1ContainerState(
                        terminated=client.V1ContainerStateTerminated(
                            exit_code=1,
                            reason="InitError",
                            message="Init failed",
                        )
                    ),
                )
            ]
        ),
    )
    assert observe_pod_termination(init_failed_pod).reason == "InitError"

    last_state_pod = client.V1Pod(
        metadata=client.V1ObjectMeta(name="pod-5"),
        status=client.V1PodStatus(
            container_statuses=[
                client.V1ContainerStatus(
                    name="stage",
                    image="alpine",
                    image_id="alpine:3",
                    ready=False,
                    restart_count=1,
                    last_state=client.V1ContainerState(
                        terminated=client.V1ContainerStateTerminated(
                            exit_code=143,
                            reason="Terminated",
                        )
                    ),
                )
            ]
        ),
    )
    assert observe_pod_termination(last_state_pod).exit_code == 143

    assert select_latest_pod_termination([]) is None
    latest = select_latest_pod_termination(
        [client.V1Pod(metadata=client.V1ObjectMeta(name="p0")), term_pod]
    )
    assert latest is not None
    assert latest.exit_code == 137


@pytest.mark.unit
def test_status_serialization_parsing_and_initialization() -> None:
    wf = _sample_workflow()
    init_status = initialize_workflow_status(wf)
    assert init_status.phase == WorkflowPhase.PENDING
    assert init_status.observed_generation == 3
    assert set(init_status.stages.keys()) == {"extract", "load"}

    patch = build_workflow_status_patch(init_status)
    assert patch["status"]["phase"] == "Pending"
    assert patch["status"]["observedGeneration"] == 3

    raw_wf = wf.to_k8s_dict(include_status=False)
    assert parse_workflow_status(raw_wf) is None
    raw_wf["status"] = patch["status"]
    assert parse_workflow_status(raw_wf) == init_status
    assert parse_batch_workflow(raw_wf).metadata.name == "demo-wf"


@pytest.mark.unit
def test_job_observation_to_stage_and_workflow_status_conversion() -> None:
    t0 = datetime(2026, 12, 18, 10, 0, tzinfo=UTC)
    wf = _sample_workflow()
    dag = WorkflowDAG.from_workflow(wf)
    extract_stage = wf.spec.stages[0]

    running_extract = StageStatus(
        phase=StagePhase.RUNNING,
        attempts=1,
        current_job_name="demo-wf-extract-1",
        started_at=t0,
        attempt_started_at=t0,
    )

    # 1. Failed Job -> Retrying via M05 retry policy
    failed_obs = observe_job(
        client.V1Job(
            metadata=client.V1ObjectMeta(name="demo-wf-extract-1", namespace="default"),
            status=client.V1JobStatus(
                failed=1,
                completion_time=t0 + timedelta(seconds=15),
                conditions=[client.V1JobCondition(type="Failed", status="True", reason="Backoff")],
            ),
        )
    )
    pod_obs = PodTerminationObservation(
        pod_name="pod-1",
        exit_code=2,
        reason="Error",
        message="Failed with Bearer secret-xyz",
    )
    retrying_status, eval_res = apply_job_observation_to_stage_status(
        extract_stage,
        wf,
        running_extract,
        failed_obs,
        pod_observation=pod_obs,
        now=t0 + timedelta(seconds=15),
    )
    assert eval_res is not None
    assert retrying_status.phase == StagePhase.RETRYING
    assert retrying_status.last_exit_code == 2
    assert retrying_status.message == f"Failed with Bearer {REDACTED_VALUE}"

    # Build workflow status while extract is retrying -> Running
    wf_status_1 = build_workflow_status(
        wf,
        dag,
        {"extract": retrying_status, "load": StageStatus(phase=StagePhase.PENDING)},
        now=t0 + timedelta(seconds=15),
    )
    assert wf_status_1.phase == WorkflowPhase.RUNNING
    assert wf_status_1.active_stages == 0
    assert wf_status_1.started_at == t0 + timedelta(seconds=15)
    assert wf_status_1.finished_at is None

    # 2. Active observation fills missing current_job_name and non-running stage is unchanged
    pending_unchanged, _ = apply_job_observation_to_stage_status(
        extract_stage,
        wf,
        StageStatus(phase=StagePhase.PENDING),
        observe_job(client.V1Job(metadata=client.V1ObjectMeta(name="j-act", namespace="default"))),
    )
    assert pending_unchanged.phase == StagePhase.PENDING

    active_updated, _ = apply_job_observation_to_stage_status(
        extract_stage,
        wf,
        StageStatus(phase=StagePhase.RUNNING, attempts=1, started_at=t0, attempt_started_at=t0),
        observe_job(
            client.V1Job(
                metadata=client.V1ObjectMeta(name="demo-wf-extract-2", namespace="default"),
                status=client.V1JobStatus(active=1),
            )
        ),
    )
    assert active_updated.current_job_name == "demo-wf-extract-2"

    # 3. Both stages succeed -> Workflow Succeeded with finished_at set
    succeeded_extract, eval_succ = apply_job_observation_to_stage_status(
        extract_stage,
        wf,
        running_extract,
        observe_job(
            client.V1Job(
                metadata=client.V1ObjectMeta(name="demo-wf-extract-2", namespace="default"),
                status=client.V1JobStatus(
                    succeeded=1,
                    completion_time=t0 + timedelta(seconds=40),
                ),
            )
        ),
    )
    assert eval_succ is None
    assert succeeded_extract.phase == StagePhase.SUCCEEDED

    wf_status_done = build_workflow_status(
        wf,
        dag,
        {
            "extract": succeeded_extract,
            "load": StageStatus(
                phase=StagePhase.SUCCEEDED, attempts=1, finished_at=t0 + timedelta(seconds=50)
            ),
        },
        current_status=wf_status_1,
        message="Completed with Bearer secret000",
        now=t0 + timedelta(seconds=50),
    )
    assert wf_status_done.phase == WorkflowPhase.SUCCEEDED
    assert wf_status_done.succeeded_stages == 2
    assert wf_status_done.finished_at == t0 + timedelta(seconds=50)
    assert wf_status_done.message == f"Completed with Bearer {REDACTED_VALUE}"
