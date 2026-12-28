-- Quality and freshness by source and run, with rejected-record rate and ingestion latency.
SELECT r.source, r.run_id, r.status, r.input_count, r.accepted_count, r.rejected_count, r.duplicate_count,
       ROUND(100.0 * r.rejected_count / NULLIF(r.input_count, 0), 2) AS rejected_pct,
       date_diff('second', CAST(f.first_arrival AS timestamp), CAST(r.end_time AS timestamp)) AS latency_seconds,
       f.last_arrival
FROM ops_runs r
LEFT JOIN (
  SELECT r2.run_id, r2.source, MIN(f.arrival_ts) AS first_arrival, MAX(f.arrival_ts) AS last_arrival
  FROM ops_runs r2 JOIN ops_files f
    ON f.source = r2.source AND f.processed_ts BETWEEN r2.start_time AND r2.end_time
  GROUP BY 1, 2
) f ON f.run_id = r.run_id AND f.source = r.source
ORDER BY r.start_time
