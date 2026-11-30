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
