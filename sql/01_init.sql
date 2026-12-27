CREATE DATABASE IF NOT EXISTS staging;
CREATE DATABASE IF NOT EXISTS storage;
CREATE DATABASE IF NOT EXISTS data_marts;

CREATE TABLE IF NOT EXISTS staging.weather_raw (
    `date` Nullable(String),
    `city` Nullable(String),
    `temperature_2m_max` Nullable(String),
    `temperature_2m_min` Nullable(String),
    `temperature_2m_mean` Nullable(String),
    `apparent_temperature_max` Nullable(String),
    `precipitation_sum` Nullable(String),
    `precipitation_hours` Nullable(String),
    `relative_humidity_2m_mean` Nullable(String),
    `wind_speed_10m_max` Nullable(String),
    `wind_direction_10m_dominant` Nullable(String),
    `shortwave_radiation_sum` Nullable(String),
    `et0_fao_evapotranspiration` Nullable(String),
    `weather_code` Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow')
) ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset)
TTL toDateTime(record_inserted_at) + INTERVAL 30 DAY DELETE;

CREATE TABLE IF NOT EXISTS staging.weather_errors (
    `date` Nullable(String),
    `city` Nullable(String),
    `temperature_2m_max` Nullable(String),
    `temperature_2m_min` Nullable(String),
    `temperature_2m_mean` Nullable(String),
    `apparent_temperature_max` Nullable(String),
    `precipitation_sum` Nullable(String),
    `precipitation_hours` Nullable(String),
    `relative_humidity_2m_mean` Nullable(String),
    `wind_speed_10m_max` Nullable(String),
    `wind_direction_10m_dominant` Nullable(String),
    `shortwave_radiation_sum` Nullable(String),
    `et0_fao_evapotranspiration` Nullable(String),
    `weather_code` Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    error_reason LowCardinality(String),
    etl_batch_id String,
    INDEX ix_error_reason error_reason TYPE set(64) GRANULARITY 1,
    INDEX ix_error_raw_time raw_record_inserted_at TYPE minmax GRANULARITY 1,
    INDEX ix_error_batch etl_batch_id TYPE bloom_filter(0.01) GRANULARITY 1
) ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (error_reason, raw_record_inserted_at, _partition, _offset);

CREATE TABLE IF NOT EXISTS storage.weather_clean (
    `date` DateTime('Asia/Kolkata'),
    `city` LowCardinality(String),
    `temperature_2m_max` Float64,
    `temperature_2m_min` Float64,
    `temperature_2m_mean` Float64,
    `apparent_temperature_max` Float64,
    `precipitation_sum` Float64,
    `precipitation_hours` Float64,
    `relative_humidity_2m_mean` Float64,
    `wind_speed_10m_max` Float64,
    `wind_direction_10m_dominant` Float64,
    `shortwave_radiation_sum` Float64,
    `et0_fao_evapotranspiration` Float64,
    `weather_code` UInt8,
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    etl_batch_id String,
    INDEX ix_temperature temperature_2m_mean TYPE minmax GRANULARITY 1,
    INDEX ix_weather_code weather_code TYPE set(32) GRANULARITY 1,
    INDEX ix_raw_time raw_record_inserted_at TYPE minmax GRANULARITY 1,
    INDEX ix_clean_batch etl_batch_id TYPE bloom_filter(0.01) GRANULARITY 1,
    PROJECTION by_day (
        SELECT * ORDER BY (`date`, city)
    )
) ENGINE = MergeTree
PARTITION BY toYear(`date`)
ORDER BY (city, `date`)
SETTINGS index_granularity = 512;

CREATE TABLE IF NOT EXISTS staging.weather_etl_watermarks (
    batch_id String,
    lower_bound DateTime64(3, 'Europe/Moscow'),
    upper_bound DateTime64(3, 'Europe/Moscow'),
    completed UInt8
) ENGINE = MergeTree
ORDER BY (lower_bound, completed, batch_id);

CREATE TABLE IF NOT EXISTS staging.weather_batch_keys (
    batch_id FixedString(64),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow')
) ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(raw_record_inserted_at)
ORDER BY (batch_id, raw_record_inserted_at, _topic, _partition, _offset)
TTL toDateTime(raw_record_inserted_at) + INTERVAL 30 DAY DELETE;

CREATE OR REPLACE VIEW staging.weather_valid_view
(
    `date` DateTime('Asia/Kolkata'),
    `city` LowCardinality(String),
    `temperature_2m_max` Float64,
    `temperature_2m_min` Float64,
    `temperature_2m_mean` Float64,
    `apparent_temperature_max` Float64,
    `precipitation_sum` Float64,
    `precipitation_hours` Float64,
    `relative_humidity_2m_mean` Float64,
    `wind_speed_10m_max` Float64,
    `wind_direction_10m_dominant` Float64,
    `shortwave_radiation_sum` Float64,
    `et0_fao_evapotranspiration` Float64,
    `weather_code` UInt8,
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow')
) AS
WITH
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end,
    q0 AS (
        SELECT *,
            toDateOrNull(`date`) AS v_date,
            toFloat64OrNull(`temperature_2m_max`) AS v_temperature_2m_max,
            toFloat64OrNull(`temperature_2m_min`) AS v_temperature_2m_min,
            toFloat64OrNull(`temperature_2m_mean`) AS v_temperature_2m_mean,
            toFloat64OrNull(`apparent_temperature_max`) AS v_apparent_temperature_max,
            toFloat64OrNull(`precipitation_sum`) AS v_precipitation_sum,
            toFloat64OrNull(`precipitation_hours`) AS v_precipitation_hours,
            toFloat64OrNull(`relative_humidity_2m_mean`) AS v_relative_humidity_2m_mean,
            toFloat64OrNull(`wind_speed_10m_max`) AS v_wind_speed_10m_max,
            toFloat64OrNull(`wind_direction_10m_dominant`) AS v_wind_direction_10m_dominant,
            toFloat64OrNull(`shortwave_radiation_sum`) AS v_shortwave_radiation_sum,
            toFloat64OrNull(`et0_fao_evapotranspiration`) AS v_et0_fao_evapotranspiration,
            toFloat64OrNull(`weather_code`) AS v_weather_code
        FROM staging.weather_raw
        WHERE record_inserted_at >= inserted_start
          AND record_inserted_at <= inserted_end
    )
SELECT
    toDateTime(concat(toString(assumeNotNull(v_date)), ' 00:00:00'), 'Asia/Kolkata') AS `date`,
    assumeNotNull(`city`) AS city,
    assumeNotNull(v_temperature_2m_max) AS `temperature_2m_max`,
    assumeNotNull(v_temperature_2m_min) AS `temperature_2m_min`,
    assumeNotNull(v_temperature_2m_mean) AS `temperature_2m_mean`,
    assumeNotNull(v_apparent_temperature_max) AS `apparent_temperature_max`,
    assumeNotNull(v_precipitation_sum) AS `precipitation_sum`,
    assumeNotNull(v_precipitation_hours) AS `precipitation_hours`,
    assumeNotNull(v_relative_humidity_2m_mean) AS `relative_humidity_2m_mean`,
    assumeNotNull(v_wind_speed_10m_max) AS `wind_speed_10m_max`,
    assumeNotNull(v_wind_direction_10m_dominant) AS `wind_direction_10m_dominant`,
    assumeNotNull(v_shortwave_radiation_sum) AS `shortwave_radiation_sum`,
    assumeNotNull(v_et0_fao_evapotranspiration) AS `et0_fao_evapotranspiration`,
    toUInt8(assumeNotNull(v_weather_code)) AS `weather_code`,
    _message_timestamp, _topic, _partition, _offset,
    record_inserted_at AS raw_record_inserted_at
FROM q0
WHERE _error IS NULL
  AND NOT (
      ifNull(v_date IS NULL OR NOT match(ifNull(q0.`date`, ''), '^[0-9]{4}-[0-9]{2}-[0-9]{2}$') OR toString(v_date) != q0.`date` OR v_date < toDate('2020-01-01') OR v_date > today(), 0)
      OR ifNull(q0.city IS NULL OR ifNull(q0.city, '') NOT IN ('Delhi', 'Mumbai', 'Kolkata', 'Chennai', 'Bengaluru', 'Hyderabad', 'Ahmedabad', 'Pune', 'Surat', 'Jaipur', 'Lucknow', 'Kanpur', 'Nagpur', 'Indore', 'Bhopal', 'Patna', 'Vadodara', 'Ludhiana', 'Agra', 'Nashik', 'Varanasi', 'Srinagar', 'Amritsar', 'Prayagraj', 'Ranchi', 'Coimbatore', 'Madurai', 'Visakhapatnam', 'Vijayawada', 'Kochi', 'Thiruvananthapuram', 'Guwahati', 'Bhubaneswar', 'Raipur', 'Chandigarh', 'Dehradun', 'Shimla', 'Jammu', 'Jodhpur', 'Gwalior', 'Mysuru', 'Mangaluru', 'Puducherry', 'Panaji', 'Shillong', 'Imphal', 'Agartala', 'Gangtok', 'Leh', 'Port Blair'), 0)
      OR ifNull(v_temperature_2m_max IS NULL OR NOT isFinite(ifNull(v_temperature_2m_max, 0)), 0)
      OR ifNull(v_temperature_2m_min IS NULL OR NOT isFinite(ifNull(v_temperature_2m_min, 0)), 0)
      OR ifNull(v_temperature_2m_mean IS NULL OR NOT isFinite(ifNull(v_temperature_2m_mean, 0)), 0)
      OR ifNull(v_apparent_temperature_max IS NULL OR NOT isFinite(ifNull(v_apparent_temperature_max, 0)), 0)
      OR ifNull(v_precipitation_sum IS NULL OR NOT isFinite(ifNull(v_precipitation_sum, 0)), 0)
      OR ifNull(v_precipitation_hours IS NULL OR NOT isFinite(ifNull(v_precipitation_hours, 0)), 0)
      OR ifNull(v_relative_humidity_2m_mean IS NULL OR NOT isFinite(ifNull(v_relative_humidity_2m_mean, 0)), 0)
      OR ifNull(v_wind_speed_10m_max IS NULL OR NOT isFinite(ifNull(v_wind_speed_10m_max, 0)), 0)
      OR ifNull(v_wind_direction_10m_dominant IS NULL OR NOT isFinite(ifNull(v_wind_direction_10m_dominant, 0)), 0)
      OR ifNull(v_shortwave_radiation_sum IS NULL OR NOT isFinite(ifNull(v_shortwave_radiation_sum, 0)), 0)
      OR ifNull(v_et0_fao_evapotranspiration IS NULL OR NOT isFinite(ifNull(v_et0_fao_evapotranspiration, 0)), 0)
      OR ifNull(v_weather_code IS NULL OR NOT isFinite(ifNull(v_weather_code, 0)), 0)
      OR ifNull(v_temperature_2m_max NOT BETWEEN -90 AND 65, 0)
      OR ifNull(v_temperature_2m_min NOT BETWEEN -90 AND 65, 0)
      OR ifNull(v_temperature_2m_mean NOT BETWEEN -90 AND 65, 0)
      OR ifNull(v_apparent_temperature_max NOT BETWEEN -90 AND 65, 0)
      OR ifNull(v_temperature_2m_min > v_temperature_2m_mean OR v_temperature_2m_mean > v_temperature_2m_max, 0)
      OR ifNull(v_precipitation_sum < 0, 0)
      OR ifNull(v_precipitation_hours NOT BETWEEN 0 AND 24, 0)
      OR ifNull(v_relative_humidity_2m_mean NOT BETWEEN 0 AND 100, 0)
      OR ifNull(v_wind_speed_10m_max < 0, 0)
      OR ifNull(v_wind_direction_10m_dominant NOT BETWEEN 0 AND 360, 0)
      OR ifNull(v_shortwave_radiation_sum < 0, 0)
      OR ifNull(v_et0_fao_evapotranspiration < 0, 0)
      OR ifNull(v_weather_code NOT IN (0, 1, 2, 3, 45, 48, 51, 53, 55, 56, 57, 61, 63, 65, 66, 67, 71, 73, 75, 77, 80, 81, 82, 85, 86, 95, 96, 99), 0)
  );

CREATE OR REPLACE VIEW staging.weather_errors_view
(
    `date` Nullable(String),
    `city` Nullable(String),
    `temperature_2m_max` Nullable(String),
    `temperature_2m_min` Nullable(String),
    `temperature_2m_mean` Nullable(String),
    `apparent_temperature_max` Nullable(String),
    `precipitation_sum` Nullable(String),
    `precipitation_hours` Nullable(String),
    `relative_humidity_2m_mean` Nullable(String),
    `wind_speed_10m_max` Nullable(String),
    `wind_direction_10m_dominant` Nullable(String),
    `shortwave_radiation_sum` Nullable(String),
    `et0_fao_evapotranspiration` Nullable(String),
    `weather_code` Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    error_reason LowCardinality(String)
) AS
WITH
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end,
    q0 AS (
        SELECT *,
            toDateOrNull(`date`) AS v_date,
            toFloat64OrNull(`temperature_2m_max`) AS v_temperature_2m_max,
            toFloat64OrNull(`temperature_2m_min`) AS v_temperature_2m_min,
            toFloat64OrNull(`temperature_2m_mean`) AS v_temperature_2m_mean,
            toFloat64OrNull(`apparent_temperature_max`) AS v_apparent_temperature_max,
            toFloat64OrNull(`precipitation_sum`) AS v_precipitation_sum,
            toFloat64OrNull(`precipitation_hours`) AS v_precipitation_hours,
            toFloat64OrNull(`relative_humidity_2m_mean`) AS v_relative_humidity_2m_mean,
            toFloat64OrNull(`wind_speed_10m_max`) AS v_wind_speed_10m_max,
            toFloat64OrNull(`wind_direction_10m_dominant`) AS v_wind_direction_10m_dominant,
            toFloat64OrNull(`shortwave_radiation_sum`) AS v_shortwave_radiation_sum,
            toFloat64OrNull(`et0_fao_evapotranspiration`) AS v_et0_fao_evapotranspiration,
            toFloat64OrNull(`weather_code`) AS v_weather_code
        FROM staging.weather_raw
        WHERE record_inserted_at >= inserted_start
          AND record_inserted_at <= inserted_end
    )
SELECT `date`, `city`, `temperature_2m_max`, `temperature_2m_min`, `temperature_2m_mean`, `apparent_temperature_max`, `precipitation_sum`, `precipitation_hours`, `relative_humidity_2m_mean`, `wind_speed_10m_max`, `wind_direction_10m_dominant`, `shortwave_radiation_sum`, `et0_fao_evapotranspiration`, `weather_code`, _message_timestamp, _topic, _partition, _offset,
    _error, _raw_message, record_inserted_at AS raw_record_inserted_at,
    multiIf(
        _error IS NOT NULL, 'kafka_json_parse_error',
        ifNull(v_date IS NULL OR NOT match(ifNull(`date`, ''), '^[0-9]{4}-[0-9]{2}-[0-9]{2}$') OR toString(v_date) != `date` OR v_date < toDate('2020-01-01') OR v_date > today(), 0), 'invalid_date',
        ifNull(city IS NULL OR ifNull(city, '') NOT IN ('Delhi', 'Mumbai', 'Kolkata', 'Chennai', 'Bengaluru', 'Hyderabad', 'Ahmedabad', 'Pune', 'Surat', 'Jaipur', 'Lucknow', 'Kanpur', 'Nagpur', 'Indore', 'Bhopal', 'Patna', 'Vadodara', 'Ludhiana', 'Agra', 'Nashik', 'Varanasi', 'Srinagar', 'Amritsar', 'Prayagraj', 'Ranchi', 'Coimbatore', 'Madurai', 'Visakhapatnam', 'Vijayawada', 'Kochi', 'Thiruvananthapuram', 'Guwahati', 'Bhubaneswar', 'Raipur', 'Chandigarh', 'Dehradun', 'Shimla', 'Jammu', 'Jodhpur', 'Gwalior', 'Mysuru', 'Mangaluru', 'Puducherry', 'Panaji', 'Shillong', 'Imphal', 'Agartala', 'Gangtok', 'Leh', 'Port Blair'), 0), 'invalid_city',
        ifNull(v_temperature_2m_max IS NULL OR NOT isFinite(ifNull(v_temperature_2m_max, 0)), 0), 'invalid_number_temperature_2m_max',
        ifNull(v_temperature_2m_min IS NULL OR NOT isFinite(ifNull(v_temperature_2m_min, 0)), 0), 'invalid_number_temperature_2m_min',
        ifNull(v_temperature_2m_mean IS NULL OR NOT isFinite(ifNull(v_temperature_2m_mean, 0)), 0), 'invalid_number_temperature_2m_mean',
        ifNull(v_apparent_temperature_max IS NULL OR NOT isFinite(ifNull(v_apparent_temperature_max, 0)), 0), 'invalid_number_apparent_temperature_max',
        ifNull(v_precipitation_sum IS NULL OR NOT isFinite(ifNull(v_precipitation_sum, 0)), 0), 'invalid_number_precipitation_sum',
        ifNull(v_precipitation_hours IS NULL OR NOT isFinite(ifNull(v_precipitation_hours, 0)), 0), 'invalid_number_precipitation_hours',
        ifNull(v_relative_humidity_2m_mean IS NULL OR NOT isFinite(ifNull(v_relative_humidity_2m_mean, 0)), 0), 'invalid_number_relative_humidity_2m_mean',
        ifNull(v_wind_speed_10m_max IS NULL OR NOT isFinite(ifNull(v_wind_speed_10m_max, 0)), 0), 'invalid_number_wind_speed_10m_max',
        ifNull(v_wind_direction_10m_dominant IS NULL OR NOT isFinite(ifNull(v_wind_direction_10m_dominant, 0)), 0), 'invalid_number_wind_direction_10m_dominant',
        ifNull(v_shortwave_radiation_sum IS NULL OR NOT isFinite(ifNull(v_shortwave_radiation_sum, 0)), 0), 'invalid_number_shortwave_radiation_sum',
        ifNull(v_et0_fao_evapotranspiration IS NULL OR NOT isFinite(ifNull(v_et0_fao_evapotranspiration, 0)), 0), 'invalid_number_et0_fao_evapotranspiration',
        ifNull(v_weather_code IS NULL OR NOT isFinite(ifNull(v_weather_code, 0)), 0), 'invalid_number_weather_code',
        ifNull(v_temperature_2m_max NOT BETWEEN -90 AND 65, 0), 'out_of_range_temperature_2m_max',
        ifNull(v_temperature_2m_min NOT BETWEEN -90 AND 65, 0), 'out_of_range_temperature_2m_min',
        ifNull(v_temperature_2m_mean NOT BETWEEN -90 AND 65, 0), 'out_of_range_temperature_2m_mean',
        ifNull(v_apparent_temperature_max NOT BETWEEN -90 AND 65, 0), 'out_of_range_apparent_temperature_max',
        ifNull(v_temperature_2m_min > v_temperature_2m_mean OR v_temperature_2m_mean > v_temperature_2m_max, 0), 'inconsistent_temperature',
        ifNull(v_precipitation_sum < 0, 0), 'invalid_precipitation',
        ifNull(v_precipitation_hours NOT BETWEEN 0 AND 24, 0), 'invalid_precipitation_hours',
        ifNull(v_relative_humidity_2m_mean NOT BETWEEN 0 AND 100, 0), 'invalid_humidity',
        ifNull(v_wind_speed_10m_max < 0, 0), 'invalid_wind_speed',
        ifNull(v_wind_direction_10m_dominant NOT BETWEEN 0 AND 360, 0), 'invalid_wind_direction',
        ifNull(v_shortwave_radiation_sum < 0, 0), 'invalid_radiation',
        ifNull(v_et0_fao_evapotranspiration < 0, 0), 'invalid_evapotranspiration',
        ifNull(v_weather_code NOT IN (0, 1, 2, 3, 45, 48, 51, 53, 55, 56, 57, 61, 63, 65, 66, 67, 71, 73, 75, 77, 80, 81, 82, 85, 86, 95, 96, 99), 0), 'invalid_weather_code',
        ''
    ) AS error_reason
FROM q0
WHERE error_reason != '';

CREATE OR REPLACE VIEW staging.weather_raw_ready
(ready UInt8) AS
SELECT uniqExact(tuple(_partition, _offset)) = length({positions:Array(Tuple(UInt64, UInt64))}) AS ready
FROM staging.weather_raw
WHERE _topic = 'weather_stream'
  AND (_partition, _offset) IN {positions:Array(Tuple(UInt64, UInt64))};

CREATE OR REPLACE VIEW staging.weather_bounds
(watermark Nullable(String), previous_time String) AS
WITH (
    SELECT coalesce(maxOrNullIf(upper_bound, completed = 1),
                    toDateTime64('1970-01-02 00:00:00.000', 3, 'Europe/Moscow'))
    FROM staging.weather_etl_watermarks
) AS previous
SELECT toString(maxOrNull(record_inserted_at)) AS watermark, toString(previous) AS previous_time
FROM staging.weather_raw
WHERE record_inserted_at > previous;

CREATE OR REPLACE VIEW staging.weather_pending_batch
(batch_id String, end_time String) AS
SELECT batch_id, toString(upper_bound) AS end_time
FROM staging.weather_etl_watermarks
WHERE lower_bound = {previous:DateTime64(3, 'Europe/Moscow')} AND completed = 0
ORDER BY upper_bound
LIMIT 1;

CREATE OR REPLACE VIEW staging.weather_batch_source
(
    batch_id String,
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow')
) AS
SELECT {batch:String} AS batch_id, _topic, _partition, _offset, record_inserted_at AS raw_record_inserted_at
FROM staging.weather_raw
WHERE record_inserted_at > {previous:DateTime64(3, 'Europe/Moscow')}
  AND record_inserted_at <= {until:DateTime64(3, 'Europe/Moscow')};

CREATE OR REPLACE VIEW staging.weather_batch_size
(records UInt64, first_time Nullable(String)) AS
SELECT count() AS records, toString(minOrNull(record_inserted_at)) AS first_time
FROM staging.weather_raw
WHERE record_inserted_at > {previous:DateTime64(3, 'Europe/Moscow')}
  AND record_inserted_at <= {until:DateTime64(3, 'Europe/Moscow')};

CREATE OR REPLACE VIEW staging.weather_key_count
(records UInt64) AS
SELECT count() AS records
FROM staging.weather_batch_keys FINAL
WHERE batch_id = {batch:String}
  AND raw_record_inserted_at BETWEEN {since:DateTime64(3, 'Europe/Moscow')} AND {until:DateTime64(3, 'Europe/Moscow')};

CREATE OR REPLACE VIEW staging.weather_saved_valid
(_topic LowCardinality(String), _partition UInt64, _offset UInt64, already_saved UInt8) AS
SELECT _topic, _partition, _offset, 1 AS already_saved
FROM storage.weather_clean
WHERE etl_batch_id = {batch:String}
  AND raw_record_inserted_at BETWEEN {since:DateTime64(3, 'Europe/Moscow')} AND {until:DateTime64(3, 'Europe/Moscow')};

CREATE OR REPLACE VIEW staging.weather_load_valid
(
    `date` DateTime('Asia/Kolkata'),
    `city` LowCardinality(String),
    `temperature_2m_max` Float64,
    `temperature_2m_min` Float64,
    `temperature_2m_mean` Float64,
    `apparent_temperature_max` Float64,
    `precipitation_sum` Float64,
    `precipitation_hours` Float64,
    `relative_humidity_2m_mean` Float64,
    `wind_speed_10m_max` Float64,
    `wind_direction_10m_dominant` Float64,
    `shortwave_radiation_sum` Float64,
    `et0_fao_evapotranspiration` Float64,
    `weather_code` UInt8,
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    etl_batch_id String
) AS
SELECT incoming.*, {batch:String} AS etl_batch_id
FROM staging.weather_valid_view(
    inserted_at_start = {since:String}, inserted_at_end = {until:String}
) AS incoming
LEFT ALL JOIN (
    SELECT * FROM staging.weather_saved_valid(
        batch = {batch:String}, since = {since:String}, until = {until:String}
    )
    WHERE {recover:UInt8} = 1
) AS saved USING (_topic, _partition, _offset)
WHERE ifNull(saved.already_saved, 0) = 0;

CREATE OR REPLACE VIEW staging.weather_saved_errors
(_topic LowCardinality(String), _partition UInt64, _offset UInt64, already_saved UInt8) AS
SELECT _topic, _partition, _offset, 1 AS already_saved
FROM staging.weather_errors
WHERE etl_batch_id = {batch:String}
  AND raw_record_inserted_at BETWEEN {since:DateTime64(3, 'Europe/Moscow')} AND {until:DateTime64(3, 'Europe/Moscow')};

CREATE OR REPLACE VIEW staging.weather_load_errors
(
    `date` Nullable(String),
    `city` Nullable(String),
    `temperature_2m_max` Nullable(String),
    `temperature_2m_min` Nullable(String),
    `temperature_2m_mean` Nullable(String),
    `apparent_temperature_max` Nullable(String),
    `precipitation_sum` Nullable(String),
    `precipitation_hours` Nullable(String),
    `relative_humidity_2m_mean` Nullable(String),
    `wind_speed_10m_max` Nullable(String),
    `wind_direction_10m_dominant` Nullable(String),
    `shortwave_radiation_sum` Nullable(String),
    `et0_fao_evapotranspiration` Nullable(String),
    `weather_code` Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    error_reason LowCardinality(String),
    etl_batch_id String
) AS
SELECT incoming.*, {batch:String} AS etl_batch_id
FROM staging.weather_errors_view(
    inserted_at_start = {since:String}, inserted_at_end = {until:String}
) AS incoming
LEFT ALL JOIN (
    SELECT * FROM staging.weather_saved_errors(
        batch = {batch:String}, since = {since:String}, until = {until:String}
    )
    WHERE {recover:UInt8} = 1
) AS saved USING (_topic, _partition, _offset)
WHERE ifNull(saved.already_saved, 0) = 0;

CREATE TABLE IF NOT EXISTS data_marts.weather_daily_mart (
    day Date, city LowCardinality(String),
    events_cnt AggregateFunction(count),
    precipitation_total AggregateFunction(sum, Float64),
    temp_avg AggregateFunction(avg, Float64),
    temp_min AggregateFunction(min, Float64),
    temp_max AggregateFunction(max, Float64),
    temp_p95 AggregateFunction(quantileTDigest(0.95), Float64),
    humidity_avg AggregateFunction(avg, Float64)
) ENGINE = AggregatingMergeTree
PARTITION BY toYear(day) ORDER BY (day, city);

CREATE MATERIALIZED VIEW IF NOT EXISTS data_marts.mv_weather_daily_mart
TO data_marts.weather_daily_mart (
    day Date,
    city LowCardinality(String),
    events_cnt AggregateFunction(count),
    precipitation_total AggregateFunction(sum, Float64),
    temp_avg AggregateFunction(avg, Float64),
    temp_min AggregateFunction(min, Float64),
    temp_max AggregateFunction(max, Float64),
    temp_p95 AggregateFunction(quantileTDigest(0.95), Float64),
    humidity_avg AggregateFunction(avg, Float64)
) AS
SELECT toDate(`date`) AS day, city,
    countState() AS events_cnt,
    sumState(precipitation_sum) AS precipitation_total,
    avgState(temperature_2m_mean) AS temp_avg,
    minState(temperature_2m_min) AS temp_min,
    maxState(temperature_2m_max) AS temp_max,
    quantileTDigestState(0.95)(temperature_2m_mean) AS temp_p95,
    avgState(relative_humidity_2m_mean) AS humidity_avg
FROM storage.weather_clean GROUP BY day, city;

CREATE OR REPLACE VIEW data_marts.weather_daily_mart_view
(
    day Date,
    city LowCardinality(String),
    events_count UInt64,
    total_precipitation Float64,
    average_temperature Float64,
    min_temperature Float64,
    max_temperature Float64,
    p95_temperature Float64,
    average_humidity Float64
) AS
SELECT day, city, countMerge(events_cnt) AS events_count,
    sumMerge(precipitation_total) AS total_precipitation,
    avgMerge(temp_avg) AS average_temperature,
    minMerge(temp_min) AS min_temperature,
    maxMerge(temp_max) AS max_temperature,
    quantileTDigestMerge(0.95)(temp_p95) AS p95_temperature,
    avgMerge(humidity_avg) AS average_humidity
FROM data_marts.weather_daily_mart GROUP BY day, city;

CREATE TABLE IF NOT EXISTS data_marts.weather_monthly_mart (
    month Date, city LowCardinality(String),
    events_cnt AggregateFunction(count),
    precipitation_total AggregateFunction(sum, Float64),
    temp_avg AggregateFunction(avg, Float64),
    temp_min AggregateFunction(min, Float64),
    temp_max AggregateFunction(max, Float64),
    temp_p95 AggregateFunction(quantileTDigest(0.95), Float64),
    humidity_avg AggregateFunction(avg, Float64)
) ENGINE = AggregatingMergeTree
PARTITION BY toYear(month) ORDER BY (month, city);

CREATE MATERIALIZED VIEW IF NOT EXISTS data_marts.mv_weather_monthly_mart
TO data_marts.weather_monthly_mart (
    month Date,
    city LowCardinality(String),
    events_cnt AggregateFunction(count),
    precipitation_total AggregateFunction(sum, Float64),
    temp_avg AggregateFunction(avg, Float64),
    temp_min AggregateFunction(min, Float64),
    temp_max AggregateFunction(max, Float64),
    temp_p95 AggregateFunction(quantileTDigest(0.95), Float64),
    humidity_avg AggregateFunction(avg, Float64)
) AS
SELECT toStartOfMonth(toDate(`date`)) AS month, city,
    countState() AS events_cnt,
    sumState(precipitation_sum) AS precipitation_total,
    avgState(temperature_2m_mean) AS temp_avg,
    minState(temperature_2m_min) AS temp_min,
    maxState(temperature_2m_max) AS temp_max,
    quantileTDigestState(0.95)(temperature_2m_mean) AS temp_p95,
    avgState(relative_humidity_2m_mean) AS humidity_avg
FROM storage.weather_clean GROUP BY month, city;

CREATE OR REPLACE VIEW data_marts.weather_monthly_mart_view
(
    month Date,
    city LowCardinality(String),
    events_count UInt64,
    total_precipitation Float64,
    average_temperature Float64,
    min_temperature Float64,
    max_temperature Float64,
    p95_temperature Float64,
    average_humidity Float64
) AS
SELECT month, city, countMerge(events_cnt) AS events_count,
    sumMerge(precipitation_total) AS total_precipitation,
    avgMerge(temp_avg) AS average_temperature,
    minMerge(temp_min) AS min_temperature,
    maxMerge(temp_max) AS max_temperature,
    quantileTDigestMerge(0.95)(temp_p95) AS p95_temperature,
    avgMerge(humidity_avg) AS average_humidity
FROM data_marts.weather_monthly_mart GROUP BY month, city;

-- Kafka создаём в конце, после всех целевых таблиц и витрин.
CREATE TABLE IF NOT EXISTS staging.weather_queue (
    `date` Nullable(String),
    `city` Nullable(String),
    `temperature_2m_max` Nullable(String),
    `temperature_2m_min` Nullable(String),
    `temperature_2m_mean` Nullable(String),
    `apparent_temperature_max` Nullable(String),
    `precipitation_sum` Nullable(String),
    `precipitation_hours` Nullable(String),
    `relative_humidity_2m_mean` Nullable(String),
    `wind_speed_10m_max` Nullable(String),
    `wind_direction_10m_dominant` Nullable(String),
    `shortwave_radiation_sum` Nullable(String),
    `et0_fao_evapotranspiration` Nullable(String),
    `weather_code` Nullable(String)
) ENGINE = Kafka SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'weather_stream',
    kafka_group_name = 'clickhouse_weather_group',
    kafka_format = 'JSONEachRow',
    kafka_handle_error_mode = 'stream',
    kafka_num_consumers = 1,
    kafka_max_block_size = 200000,
    kafka_flush_interval_ms = 5000;

CREATE MATERIALIZED VIEW IF NOT EXISTS staging.mv_weather_kafka
TO staging.weather_raw (
    `date` Nullable(String),
    `city` Nullable(String),
    `temperature_2m_max` Nullable(String),
    `temperature_2m_min` Nullable(String),
    `temperature_2m_mean` Nullable(String),
    `apparent_temperature_max` Nullable(String),
    `precipitation_sum` Nullable(String),
    `precipitation_hours` Nullable(String),
    `relative_humidity_2m_mean` Nullable(String),
    `wind_speed_10m_max` Nullable(String),
    `wind_direction_10m_dominant` Nullable(String),
    `shortwave_radiation_sum` Nullable(String),
    `et0_fao_evapotranspiration` Nullable(String),
    `weather_code` Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),
    record_inserted_at DateTime64(3, 'Europe/Moscow')
) AS
SELECT `date`, `city`, `temperature_2m_max`, `temperature_2m_min`, `temperature_2m_mean`, `apparent_temperature_max`, `precipitation_sum`, `precipitation_hours`, `relative_humidity_2m_mean`, `wind_speed_10m_max`, `wind_direction_10m_dominant`, `shortwave_radiation_sum`, `et0_fao_evapotranspiration`, `weather_code`,
    CAST(_timestamp_ms AS Nullable(DateTime64(3, 'Europe/Moscow'))) AS _message_timestamp,
    _topic, toUInt64(_partition) AS _partition, toUInt64(_offset) AS _offset,
    nullIf(_error, '') AS _error,
    nullIf(_raw_message, '') AS _raw_message,
    now64(3, 'Europe/Moscow') AS record_inserted_at
FROM staging.weather_queue;
