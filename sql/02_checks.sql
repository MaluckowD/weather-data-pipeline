-- Выполняйте после остановки генератора и обработки всех сырых записей.
-- 1. Сравнение числа сырых строк и уникальных Kafka-событий.
SELECT count() AS raw_physical, uniqExact(tuple(_topic,_partition,_offset)) AS raw_unique
FROM staging.weather_raw;
SELECT count() AS clean_rows FROM storage.weather_clean;
SELECT count() AS error_rows FROM staging.weather_errors;
SELECT error_reason, count() AS rows FROM staging.weather_errors GROUP BY error_reason ORDER BY rows DESC;
SELECT _topic,_partition,_offset,_error,_raw_message,error_reason FROM staging.weather_errors
WHERE error_reason = 'kafka_json_parse_error' LIMIT 5;
-- 2. Проверка необработанных записей в пределах срока хранения raw; ожидаемый результат — 0.
SELECT count() AS unprocessed_unique FROM (
    SELECT DISTINCT _topic,_partition,_offset FROM staging.weather_raw
    WHERE (_topic,_partition,_offset) NOT IN (
        SELECT _topic,_partition,_offset FROM storage.weather_clean
        UNION ALL SELECT _topic,_partition,_offset FROM staging.weather_errors
    )
);
SELECT count() - uniqExact(tuple(_topic,_partition,_offset)) AS duplicate_or_overlap FROM (
    SELECT _topic,_partition,_offset FROM storage.weather_clean
    UNION ALL SELECT _topic,_partition,_offset FROM staging.weather_errors
);
-- 3. Число событий в clean и обеих витринах должно совпадать.
SELECT count() AS clean_events FROM storage.weather_clean;
SELECT countMerge(events_cnt) AS daily_events FROM data_marts.weather_daily_mart;
SELECT countMerge(events_cnt) AS monthly_events FROM data_marts.weather_monthly_mart;
SELECT * FROM data_marts.weather_monthly_mart_view ORDER BY month DESC, city LIMIT 10;
SELECT city, count() AS observations, avg(temperature_2m_mean) AS avg_temp
FROM storage.weather_clean GROUP BY city ORDER BY observations DESC LIMIT 10;
