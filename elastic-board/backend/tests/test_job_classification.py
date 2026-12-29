from elastic_board.domain.jct import statistics
from elastic_board.integrations.kubernetes_jobs import reconcile


def test_deleted_job_cancelled_and_terminal_not_resurrected(store):
    item = dict(
        metadata=dict(
            uid="u",
            name="same",
            creationTimestamp="2026-01-01T00:00:00Z",
            annotations={"dlrover.io/elasticity-enabled": "false"},
        )
    )
    reconcile(store, [item], "c", "n", {"u"}, now=1800000000)
    assert store.jobs()[0]["elasticity_enabled"] is None
    reconcile(store, [], "c", "n", {"u"}, now=1800000001)
    assert store.jobs()[0]["status"] == "cancelled"
    reconcile(store, [item], "c", "n", {"u"}, now=1800000002)
    assert store.jobs()[0]["status"] == "cancelled"
    assert statistics(store.jobs(), 1800000003)["measured_jobs"] == 0


def test_scope_and_unknown_configuration(store):
    item = dict(metadata=dict(uid="u", name="no-elastic", creationTimestamp="2026-01-01T00:00:00Z"))
    reconcile(store, [item], "c", "n", {"u"}, now=1800000000)
    assert store.jobs()[0]["elasticity_enabled"] is None
    reconcile(store, [], "other", "n", {"u"}, now=1800000001)
    assert store.jobs()[0]["status"] == "running"


def test_classification_from_real_configuration():
    from elastic_board.domain.job_classification import classify_job

    job = dict(
        kind="ElasticJob",
        metadata=dict(uid="real"),
        spec=dict(replicaSpecs=dict(worker=dict(autoScale=False))),
    )
    value = classify_job(job)
    assert value["platform_task_id"] == "real"
    assert value["platform_type"] == "kubernetes"
    assert value["elasticity_enabled"] is None
    container = {"name": "main"}
    job["spec"]["replicaSpecs"]["dlrover-master"] = {
        "template": {"spec": {"containers": [container]}}
    }
    for flags, expected in [
        ("--elastic_dimension auto", True),
        ("--elastic_dimension=vertical --configmap_manual_scale_switch off", True),
        ("--configmap_manual_scale_switch on", True),
        ("--configmap_manual_scale_switch off", False),
        ("--resource_monitor_switch on", False),
        ("", False),
    ]:
        container["command"] = [
            "/bin/bash",
            "-c",
            "cd /app && python -m dlrover.python.master.main " + flags,
        ]
        assert classify_job(job)["elasticity_enabled"] == expected
    assert classify_job(job, master_enabled=True)["elasticity_enabled"]


def test_metadata_backfill_identical_snapshot(store):
    snapshot = dict(job_uid="u", status="running", lifecycle_observed_at=1)
    store.register(snapshot)
    store.register(dict(snapshot, job_type="ElasticJob", elasticity_enabled=False))
    assert store.jobs()[0]["job_type"] == "ElasticJob"
    assert store.jobs()[0]["elasticity_enabled"] is False
