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

"""Start the internal elastic dashboard API backed by MySQL."""

import argparse
import logging

import uvicorn

from elastic_board.api.server import app
from elastic_board.common.config import DEFAULT_HOST, DEFAULT_PORT
from elastic_board.common.diagnostics import failure_detail
from elastic_board.common.log import logger


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="DLRover Elastic Dashboard Server")
    parser.add_argument("--host", default=DEFAULT_HOST, help="HTTP bind address")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="HTTP listen port")
    args = parser.parse_args(argv)
    if not 1 <= args.port <= 65535:
        parser.error("--port must be between 1 and 65535")
    return args


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args()
    uvicorn.run(
        app,
        host=args.host,
        port=args.port,
        access_log=False,
        lifespan="on",
        ws="none",
    )


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        logger.error("Dashboard API stopped unexpectedly, error=%s.", failure_detail(exc))
        raise SystemExit(1) from None
