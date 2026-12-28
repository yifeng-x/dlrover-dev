# Copyright 2026 The DLRover Authors. All rights reserved.
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Record validation and serialization shared by both event stores."""
import json

from elastic_board.common.errors import ValidationError
from elastic_board.common.values import finite, seconds, text


def platform_times(submitted, completed, queued, pool, uid):
    return seconds(submitted), seconds(completed), seconds(queued), pool, uid


def event_values(event):
    if not isinstance(event, dict) or event.get("schema_version") != 1:
        raise ValidationError("Invalid event schema")
    event_id = text(event.get("event_id"), "event_id")
    text(event.get("event_type"), "event_type")
    at = event.get("occurred_at")
    if not finite(at) or at < 0 or not isinstance(event.get("job"), dict):
        raise ValidationError("Invalid event timestamp/job")
    for key in (
        "plan_id",
        "request_id",
        "phase",
        "action",
        "trigger_source",
        "execution_status",
        "recovery_status",
        "reason_code",
    ):
        if event.get(key) is not None:
            text(event[key], key)
    if event["event_type"] == "gpu_sample":
        raise ValidationError("GPU samples are collected by Prometheus")
    payload = json.dumps(
        event, sort_keys=True, ensure_ascii=False, allow_nan=False
    )
    if len(payload.encode("utf-8")) > 1024 * 1024:
        raise ValidationError("Event exceeds 1 MiB")
    return event_id, seconds(at), payload


def ordered_events(payloads):
    # Retain source order within each stored second, even after delayed delivery.
    return sorted(
        (json.loads(payload) for payload in payloads),
        key=lambda event: event["occurred_at"],
    )


def lifecycle_values(job):
    if not isinstance(job, dict):
        raise ValidationError("Invalid job")
    status = job.get("status", "unknown")
    if status not in ("running", "completed", "failed", "cancelled", "unknown"):
        raise ValidationError("Invalid lifecycle status")
    submitted, completed, observed = (
        job.get(k)
        for k in ("submitted_at", "completed_at", "lifecycle_observed_at")
    )
    for field in ("submitted_at", "completed_at", "lifecycle_observed_at"):
        value = job.get(field)
        if value is not None and (not finite(value) or value < 0):
            raise ValidationError("Invalid lifecycle timestamp: " + field)
    if observed is None:
        raise ValidationError("lifecycle_observed_at is required")
    if completed is not None and (
        status != "completed"
        or submitted is not None
        and completed < submitted
    ):
        raise ValidationError("Invalid completed lifecycle")
    job_metadata(job)
    return status, seconds(submitted), seconds(completed), seconds(observed)


def advances_lifecycle(old_status, new_status):
    # Multiple snapshots can share the same persisted second.
    return (old_status == "unknown" and new_status != "unknown"
            or old_status == "running" and new_status in ("completed", "failed", "cancelled"))


def job_metadata(job):
    result = {}
    for key in ("resource_pool", "job_type", "platform_type", "platform_task_id"):
        if key in job:
            result[key] = text(job[key], key) if job[key] is not None else None
    if result.get("job_type") == "Job":
        result["job_type"] = "Common"
    if result.get("job_type") not in (None, "Common", "ElasticJob"):
        raise ValidationError("Invalid job_type")
    if "elasticity_enabled" in job:
        value = job["elasticity_enabled"]
        if value is not None and not isinstance(value, bool):
            raise ValidationError("elasticity_enabled must be boolean or null")
        result["elasticity_enabled"] = value
    return result
