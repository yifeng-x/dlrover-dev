"""Read Kubernetes state for running ElasticJobs selected by Dashboard task sync."""
import json
import ssl
import time
from datetime import datetime
from pathlib import Path
from urllib.parse import quote
from urllib.request import Request, urlopen

from elastic_board.common.config import Settings
from elastic_board.common.log import logger
from elastic_board.domain.job_classification import classify_job


def timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() if value else None


def reconcile(store, items, cluster, namespace, candidate_uids, now=None):
    now = time.time() if now is None else now
    seen = set()
    cancelled = 0
    for item in items:
        meta = item["metadata"]
        uid = meta["uid"]
        if uid not in candidate_uids:
            continue
        seen.add(uid)
        status = item.get("status") or {}
        # ElasticJob embeds JobStatus under status.status alongside status.phase.
        details = status.get("status") or status
        conditions = details.get("conditions") or []
        completed = next((c for c in conditions if c.get("type") in ("Complete", "Succeeded")
                          and str(c.get("status")).lower() == "true"), None)
        failed = any(c.get("type") == "Failed" and str(c.get("status")).lower() == "true"
                     for c in conditions)
        phase = str(status.get("phase", "")).lower()
        state = ("completed" if completed or phase in ("succeeded", "completed") else
                 "failed" if failed or phase == "failed" else
                 "cancelled" if meta.get("deletionTimestamp") else "running")
        classification = classify_job(dict(item, kind="ElasticJob"))
        # A template may use an opaque entrypoint. Preserve a known Master snapshot.
        if classification["elasticity_enabled"] is None:
            classification.pop("elasticity_enabled")

        updated = store.register(dict(job_uid=uid, job_name=meta["name"], cluster=cluster,
                            namespace=namespace, **classification, status=state,
                            submitted_at=timestamp(meta.get("creationTimestamp")),
                            completed_at=timestamp(details.get("completionTime") or
                                (completed or {}).get("lastTransitionTime")) if state == "completed" else None,
                            lifecycle_observed_at=now))
        logger.info("Reconciled, job_uid=%s, status=%s, elasticity_enabled=%s, updated=%s.",
                     uid, state, classification.get("elasticity_enabled", "preserved"), updated)

    for job in store.jobs(cluster=cluster, job_type="ElasticJob"):
        if (job["namespace"] == namespace and job["status"] == "running"
                and job.get("platform_completed_at") is None
                and job["uid"] in candidate_uids
                and job["uid"] not in seen and (job.get("lifecycle_observed_at") or 0) < now):
            updated = store.register(dict(job_uid=job["uid"], job_name=job["name"],
                                cluster=cluster, namespace=namespace, status="cancelled",
                                submitted_at=job["submitted_at"], completed_at=None,
                                lifecycle_observed_at=now))
            if updated:
                cancelled += 1
                logger.info("Marked missing Kubernetes job cancelled, job_uid=%s, cluster=%s, namespace=%s.",
                    job["uid"], cluster, namespace)
                
    logger.info("Kubernetes reconciliation complete, cluster=%r, namespace=%r, "
                "candidates=%d, seen=%d, missing=%d, cancelled=%d.",
                cluster, namespace, len(candidate_uids), len(seen),
                len(candidate_uids) - len(seen), cancelled)


def kubernetes_get(path, timeout):
    credentials = Path("/var/run/secrets/kubernetes.io/serviceaccount")
    context = ssl.create_default_context(cafile=str(credentials / "ca.crt"))
    request = Request(
        "https://kubernetes.default.svc" + path,
        headers={"Authorization": "Bearer " + (credentials / "token").read_text().strip()},
    )
    with urlopen(request, context=context, timeout=timeout) as response:
        return json.load(response)


def local_cluster_name():
    return Settings.from_env().cluster


def cluster_elasticjobs(namespace):
    path = "/apis/elastic.iml.github.io/v1alpha1/namespaces/" + quote(namespace, safe="") + "/elasticjobs"
    return kubernetes_get(path, 20)
