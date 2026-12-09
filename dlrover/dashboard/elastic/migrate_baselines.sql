-- MySQL 8.x. Run in the dashboard database after elastic_jobs has become jobs.
-- Some installations already have jobs.resource_pool.
SET @ddl = IF(EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'jobs' AND column_name = 'resource_pool'
), 'SELECT 1', 'ALTER TABLE jobs ADD COLUMN resource_pool VARCHAR(512) NULL');
PREPARE baseline_upgrade FROM @ddl;
EXECUTE baseline_upgrade;
DEALLOCATE PREPARE baseline_upgrade;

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

-- Upgrade the original three-column table in place, retaining all snapshots.
SET @ddl = IF(EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'cluster_baselines'
      AND ((column_name = 'payload' AND data_type <> 'longtext')
           OR (column_name = 'cluster' AND collation_name <> 'utf8mb4_bin'))
), 'ALTER TABLE cluster_baselines ENGINE=InnoDB, CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin, MODIFY payload LONGTEXT NOT NULL', 'SELECT 1');
PREPARE baseline_upgrade FROM @ddl;
EXECUTE baseline_upgrade;
DEALLOCATE PREPARE baseline_upgrade;

SET @ddl = IF(EXISTS (
    SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'cluster_baselines'
      AND index_name = 'ix_cluster_baselines_cluster'
), 'SELECT 1', 'ALTER TABLE cluster_baselines ADD INDEX ix_cluster_baselines_cluster (cluster)');
PREPARE baseline_upgrade FROM @ddl;
EXECUTE baseline_upgrade;
DEALLOCATE PREPARE baseline_upgrade;

-- Add missing baseline columns together. Safe to retry after partial upgrades.
SELECT GROUP_CONCAT(CONCAT('ADD COLUMN ', fields.name, ' ', fields.definition) SEPARATOR ', ')
INTO @missing FROM (
    SELECT 'baseline_name' AS name, 'VARCHAR(512)' AS definition UNION ALL
    SELECT 'baseline_type' AS name, 'VARCHAR(16)' AS definition UNION ALL
    SELECT 'resource_pool' AS name, 'VARCHAR(512)' AS definition UNION ALL
    SELECT 'period_start' AS name, 'BIGINT' AS definition UNION ALL
    SELECT 'period_end' AS name, 'BIGINT' AS definition UNION ALL
    SELECT 'metrics_snapshot' AS name, 'JSON' AS definition UNION ALL
    SELECT 'created_at' AS name, 'BIGINT' AS definition
) fields LEFT JOIN information_schema.columns c ON c.table_schema=DATABASE()
    AND c.table_name='cluster_baselines' AND c.column_name=fields.name
WHERE c.column_name IS NULL;
SET @ddl=IF(@missing IS NULL,'SELECT 1',CONCAT('ALTER TABLE cluster_baselines ',@missing));
PREPARE baseline_upgrade FROM @ddl;
EXECUTE baseline_upgrade;
DEALLOCATE PREPARE baseline_upgrade;

-- Original snapshots did not record save time. Keep their created_at unknown.
UPDATE cluster_baselines SET
    baseline_name=JSON_UNQUOTE(JSON_EXTRACT(payload,'$.name')),
    baseline_type=JSON_UNQUOTE(JSON_EXTRACT(payload,'$.kind')),
    resource_pool=JSON_UNQUOTE(JSON_EXTRACT(payload,'$.resource_pool')),
    period_start=FLOOR(JSON_UNQUOTE(JSON_EXTRACT(payload,'$.start'))),
    period_end=FLOOR(JSON_UNQUOTE(JSON_EXTRACT(payload,'$.end'))),
    metrics_snapshot=JSON_EXTRACT(payload,'$.metrics')
WHERE baseline_type IS NULL;
UPDATE jobs SET completed_at=FLOOR(completed_at), lifecycle_observed_at=FLOOR(lifecycle_observed_at)
WHERE completed_at<>FLOOR(completed_at) OR lifecycle_observed_at<>FLOOR(lifecycle_observed_at);
SET @ddl=IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
    AND table_name='jobs' AND column_name IN ('completed_at','lifecycle_observed_at') AND data_type<>'bigint'),
    'ALTER TABLE jobs MODIFY completed_at BIGINT NULL, MODIFY lifecycle_observed_at BIGINT NULL','SELECT 1');
PREPARE baseline_upgrade FROM @ddl;
EXECUTE baseline_upgrade;
DEALLOCATE PREPARE baseline_upgrade;
