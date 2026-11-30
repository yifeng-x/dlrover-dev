-- Run against an existing jobs table. Safe to repeat.
SET @ddl = IF(EXISTS (SELECT 1 FROM information_schema.columns
    WHERE table_schema=DATABASE() AND table_name='jobs' AND column_name='platform_submitted_at'),
    'SELECT 1', 'ALTER TABLE jobs ADD COLUMN platform_submitted_at DOUBLE NULL');
PREPARE timing_upgrade FROM @ddl;
EXECUTE timing_upgrade;
DEALLOCATE PREPARE timing_upgrade;
SET @ddl = IF(EXISTS (SELECT 1 FROM information_schema.columns
    WHERE table_schema=DATABASE() AND table_name='jobs' AND column_name='platform_completed_at'),
    'SELECT 1', 'ALTER TABLE jobs ADD COLUMN platform_completed_at DOUBLE NULL');
PREPARE timing_upgrade FROM @ddl;
EXECUTE timing_upgrade;
DEALLOCATE PREPARE timing_upgrade;
SET @ddl = IF(EXISTS (SELECT 1 FROM information_schema.columns
    WHERE table_schema=DATABASE() AND table_name='jobs' AND column_name='queue_seconds'),
    'SELECT 1', 'ALTER TABLE jobs ADD COLUMN queue_seconds DOUBLE NULL');
PREPARE timing_upgrade FROM @ddl;
EXECUTE timing_upgrade;
DEALLOCATE PREPARE timing_upgrade;
