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

import math

from elastic_board.common.errors import ValidationError


def finite(value):
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
    )


def seconds(value):
    return None if value is None else math.floor(value)


def text(value, name):
    if not isinstance(value, str) or not value.strip() or len(value) > 512:
        raise ValidationError("Invalid " + name)
    return value


def obj(value):
    return value if isinstance(value, dict) else {}


def num(value):
    return value if finite(value) else None


def positive_time(value):
    return value if finite(value) and value > 0 else None


def choice(value, allowed, default="unknown"):
    return value if value in allowed else default
