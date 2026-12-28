-- MySQL 8.x / InnoDB. Execute in the target database before deploying the API.
-- Application queries need SELECT, INSERT, UPDATE, not DDL privileges.
CREATE TABLE IF NOT EXISTS jobs (
    uid VARCHAR(512) COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
    name VARCHAR(512) NOT NULL,
    cluster VARCHAR(512) COLLATE utf8mb4_bin NOT NULL,
    namespace VARCHAR(512) COLLATE utf8mb4_bin NOT NULL,
    status VARCHAR(16) NOT NULL DEFAULT 'unknown',
    submitted_at BIGINT NULL,
    completed_at BIGINT NULL,
    platform_submitted_at BIGINT NULL,
    platform_completed_at BIGINT NULL,
    queue_seconds BIGINT NULL,
    resource_pool VARCHAR(512) NULL,
    job_type VARCHAR(512) NULL,
    platform_type VARCHAR(512) NULL,
    platform_task_id VARCHAR(512) NULL,
    elasticity_enabled BOOLEAN NULL,
    lifecycle_observed_at BIGINT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS elastic_events (
    seq BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    event_id VARCHAR(512) COLLATE utf8mb4_bin NOT NULL,
    job_uid VARCHAR(512) COLLATE utf8mb4_bin NOT NULL,
    occurred_at BIGINT NOT NULL,
    payload LONGTEXT NOT NULL,
    UNIQUE KEY uq_elastic_event_id (event_id),
    KEY ix_elastic_event_job_time (job_uid, occurred_at, seq),
    CONSTRAINT fk_elastic_event_job FOREIGN KEY (job_uid) REFERENCES jobs(uid)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS cluster_baselines (
    id VARCHAR(64) NOT NULL PRIMARY KEY,
    cluster VARCHAR(512) NOT NULL,
    baseline_name VARCHAR(512),
    baseline_type VARCHAR(16),
    resource_pool VARCHAR(512),
    period_start BIGINT,
    period_end BIGINT,
    metrics_snapshot JSON,
    created_at BIGINT,
    payload LONGTEXT NOT NULL,
    KEY ix_cluster_baselines_cluster (cluster)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
