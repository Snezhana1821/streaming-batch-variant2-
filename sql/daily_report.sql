-- Суточный отчёт по времени возникновения события (event-time).
-- Для отчёта за конкретную дату замените CURRENT_DATE на нужную дату.
SELECT
    (event_time AT TIME ZONE 'UTC')::date AS event_day_utc,
    device_id,
    COUNT(*) AS events_count,
    ROUND(AVG(value)::numeric, 2) AS avg_value,
    MIN(value) AS min_value,
    MAX(value) AS max_value
FROM raw_events
WHERE (event_time AT TIME ZONE 'UTC')::date = CURRENT_DATE
GROUP BY 1, 2
ORDER BY 1, 2;
