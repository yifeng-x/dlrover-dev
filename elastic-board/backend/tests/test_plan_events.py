import pytest

from elastic_board.domain.events import PHASES, STAGES, aggregate_plan, evaluation


def test_predicted_gpu_hours_and_exploration_seconds_use_different_units():
    estimates = dict(
        current_throughput=10,
        candidate_throughput=12,
        time_gain_seconds=5,
        baseline_gpu_hours=2,
        gpu_hours_saved=0.5,
    )
    benefit = dict(objective="gpu_hours", evaluation_status="positive", estimates=estimates)
    predicted = evaluation({"benefit": benefit})
    assert predicted["valid"]
    assert predicted["gpu_seconds_saved"] == 1800
    assert predicted["gain_ratio"] == 0.25

    trial = dict(
        status="accepted",
        windows=2,
        estimates=dict(estimates, baseline_throughput=10, gpu_seconds_saved=20),
    )
    observed = evaluation({"benefit": benefit, "exploration": trial}, exploration=True)
    assert observed["gpu_seconds_saved"] == 20
    assert observed["gain_ratio"] is None
    assert not observed["valid"]


def test_late_checkpoint_and_exploration_ack_keep_original_times():
    records = [
        dict(event_type="phase_changed", phase="replacing_workers", occurred_at=10),
        dict(event_type="checkpoint_ready", occurred_at=12),
        dict(event_type="checkpoint_ready", occurred_at=14),
        dict(event_type="phase_changed", phase="completed", occurred_at=16),
        dict(event_type="control_completed", occurred_at=17),
        dict(event_type="exploration_decided", occurred_at=20, exploration={"reported": False}),
        dict(event_type="exploration_updated", occurred_at=30, exploration={"reported": True}),
    ]
    plan, attempted, evaluated_at = aggregate_plan("plan:1", records)
    assert attempted and evaluated_at == 20
    assert plan["evaluation"]["reported"] is True
    assert plan["stages"] == [
        dict(name=STAGES["checkpoint_ready"], at=10, reported_at=12, time_upper_bound=True),
        dict(name=PHASES["replacing_workers"], at=10),
        dict(name=STAGES["control_completed"], at=16),
        dict(name=STAGES["exploration_decided"], at=20),
    ]


@pytest.mark.parametrize(
    "count,basis,status,duration",
    [
        (1, None, "pending", None),
        (2, "control_estimate", "resources_restored", 10),
        (3, "worker_processes", "workers_restarted", 20),
        (4, "training_progress", "recovered", 30),
    ],
)
def test_interruption_uses_strongest_available_evidence(count, basis, status, duration):
    records = [
        dict(
            event_type="phase_changed",
            phase="save_checkpoint",
            occurred_at=10,
            execution_status="completed",
            recovery_status="pending",
            resource_observation={"matches_target": True},
        ),
        dict(event_type="control_completed", occurred_at=20),
        dict(event_type="workers_restarted", occurred_at=30),
        dict(event_type="training_recovered", occurred_at=40),
    ]
    plan, _, _ = aggregate_plan("plan:1", records[:count])
    assert plan["interruption_basis"] == basis
    assert plan["recovery_status"] == status
    assert plan["interruption_seconds"] == duration
