# Copyright 2026 The DLRover Authors. All rights reserved.
# Licensed under the Apache License, Version 2.0 (the "License");

"""Asynchronous component lifecycle snapshots for dashboard-enabled clusters.

CR creation to Master-confirmed completion is
not platform submission-to-completion JCT. Delivery is bounded best effort.
"""

import json
import os
import threading
import time
from datetime import datetime
from urllib.error import HTTPError
from urllib.parse import urlparse
from urllib.request import Request, urlopen

from dlrover.python.common.job_classification import MASTER_JOB_TYPE, classify_job
from dlrover.python.common.elastic_logging import ValidationError, failure_detail, http_failure
from dlrover.python.common.log import default_logger as logger


class MasterLifecycle:
    def __init__(self, args, url, clock=time.time, send=None):
        parsed = urlparse(url)
        if (parsed.scheme not in ("http", "https") or not parsed.hostname
                or parsed.username or parsed.password or parsed.query
                or parsed.fragment
                or parsed.path != "/api/v1/elastic/job-snapshots"):
            raise ValidationError("Invalid lifecycle endpoint")
        metadata = (getattr(args, "raw_job", None) or {}).get("metadata", {})
        if not args.job_uuid or metadata.get("uid") != args.job_uuid:
            raise ValidationError("Lifecycle requires matching ElasticJob UID")
        submitted = None
        try:
            value = datetime.fromisoformat(metadata["creationTimestamp"].replace("Z", "+00:00"))
            if value.tzinfo is not None and 0 <= value.timestamp() <= clock():
                submitted = value.timestamp()
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            logger.warning("Missing or invalid creation time, job_uid=%r, error=%s.",
                           args.job_uuid, failure_detail(exc))

        self.identity = dict(job_uid=args.job_uuid, job_name=args.job_name,
                             cluster=args.cluster, namespace=args.namespace,
                             submitted_at=submitted)
        master_job = dict(getattr(args, "raw_job", None) or {}, kind=MASTER_JOB_TYPE)
        self.identity.update(classify_job(
            master_job, master_enabled=getattr(args, "master_elasticity_enabled", None)
        ))
        logger.info(
            "Master lifecycle initialized, job_uid=%s, cluster=%s, namespace=%s, "
            "job_name=%s, elasticity_enabled=%s, submitted_at=%s.",
            args.job_uuid, args.cluster, args.namespace, args.job_name,
            self.identity["elasticity_enabled"], submitted,
        )
        self.url, self.clock = url, clock
        self.send = send or self._send
        self._lock = threading.Lock()
        self._wake = threading.Event()
        self._terminal = False
        self._closed = False
        self._snapshot = self._make("running", None)
        self._thread = threading.Thread(target=self._run, daemon=True,
                                        name="master-job-lifecycle")

    @classmethod
    def start_if_enabled(cls, args):
        url = os.getenv("DLROVER_MASTER_LIFECYCLE_URL", "")
        events = os.getenv("DLROVER_ELASTIC_EVENT_URL", "")
        if not url and events.endswith("/api/v1/elastic/events"):
            url = events.rsplit("/", 1)[0] + "/job-snapshots"
        if not url or os.getenv("DLROVER_MASTER_LIFECYCLE_ENABLED", "true").strip().lower() != "true":
            logger.warning("Master lifecycle disabled, job_uid=%r, endpoint_configured=%s.",
                         getattr(args, "job_uuid", None), bool(url))
            return None
        try:
            reporter = cls(args, url)
            reporter._thread.start()
            logger.info("Master lifecycle reporting enabled, job_uid=%s.", args.job_uuid)
            return reporter
        except Exception as exc:
            logger.warning("Master lifecycle initialization failed, job_uid=%r, error=%s.",
                           getattr(args, "job_uuid", None), failure_detail(exc))
            return None

    def _make(self, status, completed):
        return dict(self.identity, status=status, completed_at=completed,
                    lifecycle_observed_at=self.clock())

    def _send(self, snapshot):
        request = Request(self.url, data=json.dumps(snapshot).encode(),
                          headers={"Content-Type": "application/json"})
        with urlopen(request, timeout=1) as response:
            body = response.read(4097)
            ack = json.loads(body) if len(body) <= 4096 else None
            if not isinstance(ack, dict) or ack.get("recorded") is not True:
                raise ValidationError("Invalid lifecycle acknowledgement")

            changed = ack.get("inserted")
            return changed if isinstance(changed, bool) else None

    def _run(self):
        while True:
            with self._lock:
                if self._closed:
                    return
                snapshot = dict(self._snapshot)
                terminal = self._terminal
            # Retries preserve the original observation time and payload.
            for attempt in (1, 2):
                try:
                    changed = self.send(snapshot)
                    log = logger.info if terminal else logger.debug
                    log("Lifecycle snapshot acknowledged, job_uid=%s, status=%s, changed=%s.",
                        snapshot["job_uid"], snapshot["status"], changed)
                    break
                except Exception as exc:
                    logger.warning(
                        "Lifecycle delivery failed, job_uid=%s, status=%s, attempt=%d/2, error=%s.",
                        snapshot["job_uid"], snapshot["status"], attempt,
                        "HTTPError, " + http_failure(exc) if isinstance(exc, HTTPError)
                        else failure_detail(exc),
                    )
            else:
                if terminal:
                    logger.error("Lifecycle terminal delivery exhausted, job_uid=%s, status=%s.",
                                 snapshot["job_uid"], snapshot["status"])
            if terminal:
                return
            self._wake.wait(60)
            self._wake.clear()

    def finish(self, status=None):
        """Unknown/interrupted exits stop reporting without inventing success."""
        with self._lock:
            if self._terminal or self._closed:
                return
            if status in ("completed", "failed"):
                snapshot = self._make(status, self.clock() if status == "completed" else None)
                # Keep snapshots ordered even on low-resolution clocks.
                snapshot["lifecycle_observed_at"] = max(
                    snapshot["lifecycle_observed_at"],
                    self._snapshot["lifecycle_observed_at"] + 0.000001)
                logger.info("Lifecycle terminal queued, job_uid=%r, status=%s, completed_at=%s.",
                            snapshot["job_uid"], status, snapshot["completed_at"])
                self._snapshot = snapshot
                self._terminal = True
            else:
                logger.warning("Lifecycle stopped without terminal outcome, job_uid=%s.",
                               self.identity["job_uid"])
                self._closed = True
        self._wake.set()
        self._thread.join(timeout=2)
        if self._thread.is_alive():
            logger.warning("Lifecycle shutdown timed out, job_uid=%s, terminal=%s.",
                           self.identity["job_uid"], self._terminal)
