\echo '== Row counts =='
SELECT 'events' AS table_name, count(*) FROM events
UNION ALL SELECT 'bad_records', count(*) FROM bad_records
UNION ALL SELECT 'event_counts_5m', count(*) FROM event_counts_5m
UNION ALL SELECT 'batch_audit', count(*) FROM batch_audit;

\echo '== Validation totals (stage 1, from batch_audit) =='
SELECT count(*) AS batches, sum(total_rows) AS total, sum(good_rows) AS good,
       sum(bad_rows) AS bad,
       round(100.0 * sum(bad_rows) / nullif(sum(total_rows), 0), 2) AS bad_pct,
       round(avg(gx_duration_ms)) AS avg_gx_ms
FROM batch_audit;

\echo '== Top failure reasons =='
SELECT failure_reasons, count(*) AS n
FROM bad_records GROUP BY 1 ORDER BY 2 DESC LIMIT 12;

\echo '== Latest 5-minute windows =='
SELECT to_char(window_start, 'YYYY-MM-DD HH24:MI') AS window_start, event_type,
       event_count, unique_users, round(revenue::numeric, 2) AS revenue,
       round(avg_duration_ms::numeric) AS avg_ms
FROM event_counts_5m
ORDER BY window_start DESC, event_count DESC LIMIT 18;

\echo '== Aggregation stage: rows dropped by watermark =='
SELECT query_name, count(*) AS batches, sum(num_input_rows) AS input_rows,
       sum(rows_dropped_by_watermark) AS dropped_by_watermark
FROM stream_progress GROUP BY 1 ORDER BY 1;
