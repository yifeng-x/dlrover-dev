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

from sqlalchemy import (
    JSON,
    BigInteger,
    Column,
    Index,
    String,
)
from sqlalchemy.dialects import mysql

from .base import Base, identifier


class ClusterBaseline(Base):
    __tablename__ = "cluster_baselines"
    __table_args__ = (
        Index("ix_cluster_baselines_cluster", "cluster"),
        {"mysql_engine": "InnoDB", "mysql_charset": "utf8mb4", "mysql_collate": "utf8mb4_bin"},
    )
    id = Column(String(64), primary_key=True)
    cluster = Column(identifier(), nullable=False)
    baseline_name = Column(String(512))
    baseline_type = Column(String(16))
    resource_pool = Column(identifier())
    period_start = Column(BigInteger)
    period_end = Column(BigInteger)
    metrics_snapshot = Column(JSON)
    created_at = Column(BigInteger)
    payload = Column(mysql.LONGTEXT(), nullable=False)
