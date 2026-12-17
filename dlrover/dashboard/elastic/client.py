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

"""Opt-in Master -> API event sink. Original logs remain the replay source."""

import json
import queue
import threading
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import Request, urlopen

from dlrover.python.common.elastic_logging import failure_detail, http_failure
from dlrover.python.common.log import default_logger as logger


class HTTPEventSink:
    def __init__(self, url, timeout=1):
        parsed = urlparse(url)
        if (
            parsed.scheme not in ("http", "https")
            or not parsed.hostname
            or parsed.username
            or parsed.password
            or parsed.query
            or parsed.fragment
            or parsed.path != "/api/v1/elastic/events"
        ):
            raise ValueError("Configure an events endpoint")
        self.url, self.timeout = url, timeout

    def __call__(self, event):
        payload = json.dumps(
            event, allow_nan=False, ensure_ascii=False
        ).encode("utf-8")
        self.send_payload(payload)

    def send_payload(self, payload):
        request = Request(
            self.url,
            data=payload,
            headers={"Content-Type": "application/json"},
        )
        # Reuse the event ID on retry: a timeout may follow a committed write.
        for attempt in range(2):
            try:
                with urlopen(request, timeout=self.timeout) as response:
                    body = response.read(4097)
                    ack = json.loads(body) if len(body) <= 4096 else None
                    if not isinstance(ack, dict) or ack.get("recorded") is not True:
                        raise ValueError("Invalid event acknowledgement")
                return
            except HTTPError as exc:
                logger.warning("Elastic event rejected, attempt=%d/2, %s.",
                               attempt + 1, http_failure(exc))
                if attempt or exc.code not in (408, 429, 500, 502, 503, 504):
                    raise RuntimeError(
                        "Event service rejected delivery"
                    ) from None
            except (URLError, TimeoutError, OSError) as exc:
                logger.warning("Elastic event request failed, attempt=%d/2, error=%s.",
                               attempt + 1, failure_detail(exc))
                if attempt:
                    raise RuntimeError("Event service unavailable") from None


class AsyncHTTPEventSink:
    """Bounded best-effort delivery; controller threads never wait on network I/O.

    Logs are the replay source. Full queues and oversized events are dropped
    from HTTP delivery. A stuck DNS/socket call occupies only this daemon,
    never creates additional threads, and cannot delay process termination.
    """

    def __init__(self, url, capacity=32):
        if capacity <= 0:
            raise ValueError("Event queue capacity must be positive")
        self._client = HTTPEventSink(url)
        self._queue = queue.Queue(maxsize=capacity)
        self.dropped = 0
        self.failed = 0
        self._worker = threading.Thread(
            target=self._run, name="elastic-event-delivery", daemon=True
        )
        self._worker.start()

    def __call__(self, event):
        payload = json.dumps(
            event, allow_nan=False, ensure_ascii=False
        ).encode("utf-8")
        if len(payload) > 1024 * 1024:
            self.dropped += 1
            logger.warning("Elastic event dropped, reason=oversized, bytes=%d, dropped=%d.",
                           len(payload), self.dropped)
            return
        try:
            self._queue.put_nowait((event.get("event_id"), payload))
        except queue.Full:
            self.dropped += 1
            logger.warning("Elastic event dropped, reason=queue_full, event_id=%.128r, dropped=%d.",
                           event.get("event_id"), self.dropped)

    def _run(self):
        while True:
            event_id, payload = self._queue.get()
            try:
                self._client.send_payload(payload)
            except Exception as exc:
                # Never propagate delivery failures to control/recovery paths.
                self.failed += 1
                logger.warning("Elastic event delivery failed, event_id=%.128r, failed=%d, error=%s.",
                               event_id, self.failed, failure_detail(exc))
            finally:
                self._queue.task_done()
