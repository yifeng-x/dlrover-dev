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
    BigInteger,
    Boolean,
    Column,
    String,
)

from .base import Base, identifier


class ElasticJob(Base):
    __tablename__ = "jobs"
    __table_args__ = {
        "mysql_engine": "InnoDB",
        "mysql_charset": "utf8mb4",
        "mysql_collate": "utf8mb4_bin",
    }

    uid = Column(identifier(), primary_key=True)
    name = Column(String(512), nullable=False)
    cluster = Column(identifier(), nullable=False)
    namespace = Column(identifier(), nullable=False)
    status = Column(String(16), nullable=False, server_default="unknown")
    submitted_at = Column(BigInteger)
    completed_at = Column(BigInteger)
    lifecycle_observed_at = Column(BigInteger)
    platform_submitted_at = Column(BigInteger)
    platform_completed_at = Column(BigInteger)
    queue_seconds = Column(BigInteger)
    resource_pool = Column(String(512))
    job_type = Column(String(512))
    platform_type = Column(String(512))
    platform_task_id = Column(String(512))
    elasticity_enabled = Column(Boolean)

    def to_dict(self):
        return {column.name: getattr(self, column.name) for column in self.__table__.columns}
