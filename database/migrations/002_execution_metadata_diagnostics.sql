-- Adds diagnostics for legacy NULL configuration/resource metadata without
-- inventing settings or measurements. Safe to apply after migration 001.
BEGIN;

ALTER TABLE etl_executions
    ADD COLUMN IF NOT EXISTS configuration_metadata_error TEXT;

ALTER TABLE etl_task_metadata
    ADD COLUMN IF NOT EXISTS resource_metrics_error TEXT;

UPDATE etl_executions
SET configuration_metadata_error =
    'Legacy execution: configuration was not captured; original values are unavailable'
WHERE source_size_bytes IS NULL
  AND batch_size IS NULL
  AND resource_memory_limit_bytes IS NULL
  AND configuration_metadata_error IS NULL;

UPDATE etl_task_metadata
SET resource_metrics_error =
    'Legacy execution: resource metrics were not diagnosed; original cause is unavailable'
WHERE cpu_percent IS NULL
  AND memory_percent IS NULL
  AND duration_sec > 0
  AND resource_metrics_error IS NULL;

UPDATE etl_task_metadata
SET resource_metrics_error = 'No measured task operation was recorded'
WHERE cpu_percent IS NULL
  AND memory_percent IS NULL
  AND duration_sec = 0
  AND resource_metrics_error IS NULL;

CREATE OR REPLACE VIEW ml_training_data AS
SELECT m.etl_run_id,
       m.task_name,
       e.scenario,
       m.failure_origin,
       'ETL_TASK_STATUS'::TEXT AS label_source,
       e.source_size_bytes,
       e.requested_record_limit,
       e.effective_record_limit,
       e.batch_size,
       e.resource_memory_limit_bytes,
       m.task_position,
       e.task_count,
       h.historical_task_execution_count,
       h.historical_task_failure_rate,
       h.historical_avg_duration_sec,
       h.historical_avg_cpu_percent,
       h.historical_avg_memory_percent,
       CASE m.status WHEN 'SUCCESS' THEN 0 WHEN 'FAILURE' THEN 1 END AS task_failure,
       e.configuration_metadata_error,
       m.resource_metrics_error
FROM etl_task_metadata m
JOIN etl_executions e USING (etl_run_id)
LEFT JOIN LATERAL (
    SELECT COUNT(*)::BIGINT AS historical_task_execution_count,
           AVG(CASE p.status WHEN 'FAILURE' THEN 1.0 WHEN 'SUCCESS' THEN 0.0 END) AS historical_task_failure_rate,
           AVG(p.duration_sec) AS historical_avg_duration_sec,
           AVG(p.cpu_percent) AS historical_avg_cpu_percent,
           AVG(p.memory_percent) AS historical_avg_memory_percent
    FROM etl_task_metadata p
    JOIN etl_executions prior USING (etl_run_id)
    WHERE p.task_name = m.task_name
      AND p.status IN ('SUCCESS', 'FAILURE')
      AND prior.ended_at IS NOT NULL
      AND prior.ended_at < e.started_at
) h ON TRUE
WHERE m.status IN ('SUCCESS', 'FAILURE');

COMMIT;
