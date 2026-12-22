CREATE DATABASE IF NOT EXISTS vineyard_analytics;

CREATE TABLE IF NOT EXISTS vineyard_analytics.weather_fact (
    region_code LowCardinality(String), region_name String,
    recorded_at DateTime('UTC'), temp_2m Float64, precipitation Float64,
    wind_speed Float64, soil_temp Float64, source LowCardinality(String),
    loaded_at DateTime64(3, 'UTC') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(loaded_at)
ORDER BY (region_code, recorded_at);

CREATE TABLE IF NOT EXISTS vineyard_analytics.yield_forecast (
    region_code LowCardinality(String), variety LowCardinality(String), year UInt16,
    forecast_yield Float64, sum_precip Float64, model_version String,
    created_at DateTime64(3, 'UTC') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(created_at)
ORDER BY (region_code, variety, year, model_version);

CREATE TABLE IF NOT EXISTS vineyard_analytics.varieties_dim (
    name String, type String, frost_resistance Int32, heat_sum_required Int32,
    drought_tolerance String, maturation_days Int32
) ENGINE = MergeTree ORDER BY name;

CREATE TABLE IF NOT EXISTS vineyard_analytics.etl_watermark (
    pipeline String, last_at DateTime('UTC'), last_id UInt64,
    updated_at DateTime64(3, 'UTC') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(updated_at) ORDER BY pipeline;

CREATE TABLE IF NOT EXISTS vineyard_analytics.weather_daily (
    region_code LowCardinality(String), day Date,
    temperature_state AggregateFunction(avg, Float64),
    precipitation_state AggregateFunction(sum, Float64),
    wind_state AggregateFunction(avg, Float64)
) ENGINE = AggregatingMergeTree ORDER BY (region_code, day);

CREATE MATERIALIZED VIEW IF NOT EXISTS vineyard_analytics.weather_daily_mv
TO vineyard_analytics.weather_daily AS
SELECT region_code, toDate(recorded_at) AS day,
       avgState(temp_2m) AS temperature_state,
       sumState(precipitation) AS precipitation_state,
       avgState(wind_speed) AS wind_state
FROM vineyard_analytics.weather_fact GROUP BY region_code, day;

CREATE VIEW IF NOT EXISTS vineyard_analytics.weather_daily_read AS
SELECT region_code, day, avgMerge(temperature_state) AS avg_temp,
       sumMerge(precipitation_state) AS total_precipitation,
       avgMerge(wind_state) AS avg_wind
FROM vineyard_analytics.weather_daily GROUP BY region_code, day;

CREATE TABLE IF NOT EXISTS vineyard_analytics.realtime_predictions (
    event_id String, region_code LowCardinality(String), variety LowCardinality(String),
    timestamp DateTime64(3, 'UTC'), air_temp Float64, soil_temp Float64,
    humidity Float64, precipitation Float64, wind_speed Float64,
    predicted_yield Float64, model_version String,
    processed_at DateTime64(3, 'UTC') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(processed_at) ORDER BY (region_code, timestamp, event_id);

CREATE TABLE IF NOT EXISTS vineyard_analytics.processing_errors (
    event_id String, original_message String, error String,
    failed_at DateTime64(3, 'UTC')
) ENGINE = ReplacingMergeTree(failed_at) ORDER BY event_id;

-- Пример запроса для BI: прогноз по регионам и сортам.
SELECT region_code, variety, model_version, avg(forecast_yield) AS forecast_yield
FROM vineyard_analytics.yield_forecast FINAL
GROUP BY region_code, variety, model_version ORDER BY region_code, variety;

-- Сравнение сортов с характеристиками из справочника.
SELECT f.variety, d.type, d.heat_sum_required, avg(f.forecast_yield) AS mean_yield
FROM vineyard_analytics.yield_forecast AS f FINAL
JOIN vineyard_analytics.varieties_dim AS d ON f.variety = d.name
WHERE f.model_version = 'vineyard_yield_catboost:v1'
GROUP BY f.variety, d.type, d.heat_sum_required ORDER BY mean_yield DESC;

-- Изменение прогноза год к году, защита от деления на ноль.
WITH history AS (
 SELECT region_code, variety, model_version, year, forecast_yield,
 lagInFrame(toNullable(forecast_yield), 1, NULL) OVER (
   PARTITION BY region_code, variety, model_version ORDER BY year
   ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS yield_prev
 FROM vineyard_analytics.yield_forecast FINAL
)
SELECT region_code, variety, year-1 AS year_prev, year AS year_curr,
       yield_prev, forecast_yield AS yield_curr,
       100*(forecast_yield-yield_prev)/nullIf(yield_prev,0) AS delta_percent
FROM history
WHERE year=2024 AND model_version='vineyard_yield_catboost:v1' AND delta_percent < -15
ORDER BY delta_percent;

-- Заморозки: берём последние пять минут, не весь архив.
SELECT region_code, min(air_temp) AS min_temp
FROM vineyard_analytics.realtime_predictions FINAL
WHERE timestamp >= now()-INTERVAL 5 MINUTE
GROUP BY region_code HAVING min_temp < 2;
