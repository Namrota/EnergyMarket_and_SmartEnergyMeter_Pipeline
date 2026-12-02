# Databricks notebook source
# MAGIC %md
# MAGIC # SMARD Gold Transformation
# MAGIC
# MAGIC ## Objective
# MAGIC Transform validated Silver electricity market data into
# MAGIC business-ready analytical Delta tables.
# MAGIC
# MAGIC ## Output tables
# MAGIC 1. daily_energy_summary
# MAGIC 2. demand_forecast_accuracy
# MAGIC 3. renewables_price_analysis
# MAGIC 4. market_price_comparison
# MAGIC
# MAGIC ## Data quality
# MAGIC - Hourly and daily completeness
# MAGIC - Daylight saving time handling
# MAGIC - Nuclear structural-zero business rule
# MAGIC - Timestamp uniqueness
# MAGIC - Forecast accuracy reconciliation
# MAGIC - Market price coverage

# COMMAND ----------

import sys
import importlib

# libraries to handle date boundaries, time zones and daylight savings
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

# library to handle dataframes
from pyspark.sql import functions as F

workspace_path = "/Workspace/energy_market_data"

if workspace_path not in sys.path:
    sys.path.insert(0, workspace_path)

importlib.invalidate_caches()

import smard_config as cfg

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

from datetime import datetime, timedelta, date
from zoneinfo import ZoneInfo

# Calculate yesterday in Germany's local timezone
today = datetime.now(
    ZoneInfo(cfg.TIMEZONE)
).date()

default_end_date = (
    today - timedelta(days=1)
).isoformat()

# Create a notebook parameter
dbutils.widgets.text(
    "reporting_end_date",
    default_end_date,
    "Reporting End Date"
)

# Retrieve the parameter value
REPORTING_END_DATE = dbutils.widgets.get(
    "reporting_end_date"
).strip()

if REPORTING_END_DATE in ("", "auto"):
    REPORTING_END_DATE = default_end_date
    
# Validate reporting date
if not (
    date.fromisoformat(cfg.START_DATE)
    <= date.fromisoformat(REPORTING_END_DATE)
    < today
):
    raise ValueError("Invalid reporting end date")

print("Reporting start date:", cfg.START_DATE)
print("Reporting end date:", REPORTING_END_DATE)

# COMMAND ----------

print("Silver schema:", cfg.SILVER_SCHEMA)
print("Gold schema:", cfg.GOLD_SCHEMA)

print("Start date:", cfg.START_DATE)
print("End date:", REPORTING_END_DATE)
print("Timezone:", cfg.TIMEZONE)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Create a reporting calendar

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW reporting_calendar AS

WITH calendar AS (
    SELECT EXPLODE(
        SEQUENCE(
            DATE '{cfg.START_DATE}',
            DATE '{REPORTING_END_DATE}',
            INTERVAL 1 DAY
        )
    ) AS date_local
)

SELECT
    date_local,

    CAST(
        (
            UNIX_TIMESTAMP(
                TO_UTC_TIMESTAMP(
                    CAST(DATE_ADD(date_local, 1) AS TIMESTAMP),
                    '{cfg.TIMEZONE}'
                )
            )
            -
            UNIX_TIMESTAMP(
                TO_UTC_TIMESTAMP(
                    CAST(date_local AS TIMESTAMP),
                    '{cfg.TIMEZONE}'
                )
            )
        ) / 3600 AS INT
    ) AS expected_hours

FROM calendar
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### daily_metric_quality

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW daily_metric_quality AS

WITH daily_observations AS (

    SELECT
        date_local,
        filter_id,
        COUNT(DISTINCT timestamp_ms) AS available_hours,
        SUM(demand_mwh) AS observed_mwh

    FROM {cfg.SILVER_SCHEMA}.electricity_consumption

    WHERE quality_status = 'PRESENT'
        AND demand_mwh IS NOT NULL
        AND region = 'DE'
        AND resolution = 'hour'

    GROUP BY date_local, filter_id

    UNION ALL

    SELECT
        date_local,
        filter_id,
        COUNT(DISTINCT timestamp_ms),
        SUM(generation_mwh)

    FROM {cfg.SILVER_SCHEMA}.electricity_generation_renewables

    WHERE quality_status = 'PRESENT'
        AND generation_mwh IS NOT NULL
        AND region = 'DE'
        AND resolution = 'hour'

    GROUP BY date_local, filter_id

    UNION ALL

    SELECT
        date_local,
        filter_id,
        COUNT(DISTINCT timestamp_ms),
        SUM(generation_mwh)

    FROM {cfg.SILVER_SCHEMA}.electricity_generation_non_renewables

    WHERE quality_status = 'PRESENT'
        AND generation_mwh IS NOT NULL
        AND region = 'DE'
        AND resolution = 'hour'

    GROUP BY date_local, filter_id

    UNION ALL

    SELECT
        date_local,
        filter_id,
        COUNT(DISTINCT timestamp_ms),
        SUM(energy_mwh)

    FROM {cfg.SILVER_SCHEMA}.electricity_storage

    WHERE quality_status = 'PRESENT'
        AND energy_mwh IS NOT NULL
        AND region = 'DE'
        AND resolution = 'hour'

    GROUP BY date_local, filter_id

),

expected_metrics AS (

    SELECT *
    FROM VALUES
        ('410'),
        ('411'),
        ('4359'),
        ('4066'),
        ('4067'),
        ('4068'),
        ('1225'),
        ('1226'),
        ('1228'),
        ('1223'),
        ('4069'),
        ('4071'),
        ('1224'),
        ('1227'),
        ('4387'),
        ('4070')

    AS metrics(filter_id)

)

SELECT
    c.date_local,
    m.filter_id,
    c.expected_hours,

    COALESCE(d.available_hours, 0) AS available_hours,

    c.expected_hours - COALESCE(d.available_hours, 0)
        AS missing_hours,

    d.observed_mwh,

    CASE
        WHEN d.available_hours = c.expected_hours
        THEN d.observed_mwh
        ELSE NULL
    END AS complete_daily_mwh,

    ROUND(
        COALESCE(d.available_hours, 0) * 100.0 /
        c.expected_hours,
        2
    ) AS coverage_pct,

    CASE
        WHEN d.available_hours = c.expected_hours
            THEN 'COMPLETE'

        WHEN COALESCE(d.available_hours, 0) = 0
            THEN 'UNAVAILABLE'

        ELSE 'INCOMPLETE'
    END AS completeness_status

FROM reporting_calendar c

CROSS JOIN expected_metrics m

LEFT JOIN daily_observations d
    ON c.date_local = d.date_local
    AND m.filter_id = d.filter_id
""")

print("daily_metric_quality created successfully!")

# COMMAND ----------

# MAGIC %md
# MAGIC #### Create `daily_energy_summary`

# COMMAND ----------


spark.sql(f"""
CREATE OR REPLACE TABLE {cfg.GOLD_SCHEMA}.daily_energy_summary
USING DELTA
AS   

WITH adjusted_metrics AS (
    SELECT *,
        CASE
            WHEN filter_id = '1224'AND date_local >= DATE '2023-04-16'
            THEN COALESCE(observed_mwh, 0)
            ELSE complete_daily_mwh
        END AS daily_mwh
    FROM daily_metric_quality

),
daily_energy AS (
    SELECT date_local, MAX(expected_hours) AS expected_hours,
        -- Electricity consumption
        MAX(CASE WHEN filter_id = '410'
            THEN daily_mwh END) AS actual_demand_mwh,
        MAX(CASE WHEN filter_id = '411'
            THEN daily_mwh END) AS forecast_demand_mwh,
        MAX(CASE WHEN filter_id = '4359'
            THEN daily_mwh END) AS residual_load_mwh,
        -- Renewable generation
        MAX(CASE WHEN filter_id = '4066'
            THEN daily_mwh END) AS biomass_mwh,
        MAX(CASE WHEN filter_id = '4067'
            THEN daily_mwh END) AS onshore_wind_mwh,
        MAX(CASE WHEN filter_id = '4068'
            THEN daily_mwh END) AS solar_mwh,
        MAX(CASE WHEN filter_id = '1225'
            THEN daily_mwh END) AS offshore_wind_mwh,
        MAX(CASE WHEN filter_id = '1226'
            THEN daily_mwh END) AS hydropower_mwh,
        MAX(CASE WHEN filter_id = '1228'
            THEN daily_mwh END) AS other_renewables_mwh,
        -- Non-renewable generation
        MAX(CASE WHEN filter_id = '1223'
            THEN daily_mwh END) AS lignite_mwh,
        MAX(CASE WHEN filter_id = '4069'
            THEN daily_mwh END) AS hard_coal_mwh,
        MAX(CASE WHEN filter_id = '4071'
            THEN daily_mwh END) AS natural_gas_mwh,
        MAX(CASE WHEN filter_id = '1224'
            THEN daily_mwh END) AS nuclear_mwh,
        MAX(CASE WHEN filter_id = '1227'
            THEN daily_mwh END) AS other_conventional_mwh,
        -- Pumped storage
        MAX(CASE WHEN filter_id = '4387'
            THEN daily_mwh END) AS storage_consumption_mwh,
        MAX(CASE WHEN filter_id = '4070'
            THEN daily_mwh END) AS storage_generation_mwh,
        -- Data quality indicators
        MAX(CASE WHEN filter_id = '410'
            THEN available_hours END)
            AS available_demand_hours,
        MAX(CASE WHEN filter_id = '410'
            THEN coverage_pct END)
            AS demand_coverage_pct,
        MAX(CASE WHEN filter_id = '410'
            THEN completeness_status END)
            AS demand_completeness_status,
        MAX(
            CASE WHEN filter_id = '1224'
                AND date_local >= DATE '2023-04-16'
            THEN missing_hours
            ELSE 0
            END
        ) AS nuclear_assumed_zero_hours,
        MAX(
            CASE WHEN filter_id = '1224' THEN

                CASE
                    WHEN available_hours = expected_hours
                        THEN 'SOURCE_VALUE'

                    WHEN date_local >= DATE '2023-04-16'
                        AND available_hours = 0
                        THEN 'STRUCTURAL_ZERO'

                    WHEN date_local >= DATE '2023-04-16'
                        THEN 'PARTIALLY_IMPUTED'

                    ELSE 'MISSING_VALUE'

                END

            END
        ) AS nuclear_quality_status

    FROM adjusted_metrics

    GROUP BY date_local

),
-- Calculate renewable and non-renewable totals
generation_categories AS (
    SELECT *,
        (
            biomass_mwh +
            onshore_wind_mwh +
            solar_mwh +
            offshore_wind_mwh +
            hydropower_mwh +
            other_renewables_mwh
        ) AS renewable_generation_mwh,

        (
            lignite_mwh +
            hard_coal_mwh +
            natural_gas_mwh +
            nuclear_mwh +
            other_conventional_mwh
        ) AS non_renewable_generation_mwh

    FROM daily_energy

),
-- Calculate total daily generation

total_generation AS (
    SELECT *,
        (
            renewable_generation_mwh +
            non_renewable_generation_mwh +
            storage_generation_mwh
        ) AS total_generation_mwh

    FROM generation_categories

)
-- Calculate final KPIs
SELECT *,
    ROUND(
        renewable_generation_mwh /
        NULLIF(total_generation_mwh, 0) * 100,
        2
    ) AS renewable_share_pct,
    CASE
        WHEN total_generation_mwh IS NOT NULL
        THEN 'COMPLETE'
        ELSE 'INCOMPLETE'
    END AS generation_completeness_status
FROM total_generation
ORDER BY date_local
""")

print("daily_energy_summary created successfully!")


# COMMAND ----------

display(spark.sql(f"""
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT date_local) AS distinct_dates,
    MIN(date_local) AS start_date,
    MAX(date_local) AS end_date,
    SUM(expected_hours) AS total_expected_hours
FROM {cfg.GOLD_SCHEMA}.daily_energy_summary
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Demand Forecast Accuracy
# MAGIC
# MAGIC
# MAGIC Calculate daily electricity demand forecast accuracy using:
# MAGIC - Mean Absolute Error (MAE)
# MAGIC - Root Mean Squared Error (RMSE)
# MAGIC - Forecast Bias
# MAGIC - Hourly matched coverage

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {cfg.GOLD_SCHEMA}.demand_forecast_accuracy
USING DELTA AS

WITH actual_demand AS (

    SELECT
        timestamp_ms,
        timestamp_utc,
        date_local,
        demand_mwh AS actual_demand_mwh

    FROM {cfg.SILVER_SCHEMA}.electricity_consumption

    WHERE demand_type = 'Actual'
        AND quality_status = 'PRESENT'
        AND region = 'DE'
        AND resolution = 'hour'

),

forecast_demand AS (

    SELECT
        timestamp_ms,
        timestamp_utc,
        date_local,
        demand_mwh AS forecast_demand_mwh

    FROM {cfg.SILVER_SCHEMA}.electricity_consumption

    WHERE demand_type = 'Forecast'
        AND quality_status = 'PRESENT'
        AND region = 'DE'
        AND resolution = 'hour'

),

hourly_forecast_errors AS (

    SELECT
        a.timestamp_ms,
        a.timestamp_utc,
        a.date_local,
        a.actual_demand_mwh,
        f.forecast_demand_mwh,

        f.forecast_demand_mwh - a.actual_demand_mwh
            AS forecast_error_mwh,

        ABS(f.forecast_demand_mwh - a.actual_demand_mwh)
            AS absolute_error_mwh,

        POWER(f.forecast_demand_mwh - a.actual_demand_mwh, 2)
            AS squared_error_mwh2

    FROM actual_demand a

    INNER JOIN forecast_demand f
        ON a.timestamp_ms = f.timestamp_ms

    WHERE a.date_local BETWEEN
        '{cfg.START_DATE}' AND '{REPORTING_END_DATE}'

),

daily_forecast_accuracy AS (

    SELECT
        date_local,

        COUNT(DISTINCT timestamp_ms) AS paired_hours,

        SUM(actual_demand_mwh)
            AS paired_actual_demand_mwh,

        SUM(forecast_demand_mwh)
            AS paired_forecast_demand_mwh,

        AVG(absolute_error_mwh) AS mae_mwh,

        SQRT(AVG(squared_error_mwh2)) AS rmse_mwh,

        AVG(forecast_error_mwh) AS forecast_bias_mwh

    FROM hourly_forecast_errors

    GROUP BY date_local

)

SELECT
    c.date_local,
    c.expected_hours,

    COALESCE(d.paired_hours, 0) AS paired_hours,

    c.expected_hours - COALESCE(d.paired_hours, 0)
        AS missing_paired_hours,

    d.paired_actual_demand_mwh,
    d.paired_forecast_demand_mwh,

    d.mae_mwh,
    d.rmse_mwh,
    d.forecast_bias_mwh,

    ROUND(
        COALESCE(d.paired_hours, 0) * 100.0 /
        c.expected_hours,
        2
    ) AS coverage_pct,

    CASE
        WHEN d.paired_hours = c.expected_hours
            THEN 'COMPLETE'

        WHEN COALESCE(d.paired_hours, 0) = 0
            THEN 'UNAVAILABLE'

        ELSE 'INCOMPLETE'

    END AS completeness_status

FROM reporting_calendar c

LEFT JOIN daily_forecast_accuracy d
    ON c.date_local = d.date_local
""")

print("demand_forecast_accuracy created successfully!")

# COMMAND ----------

# Row count, uniqueness and date coverage

display(spark.sql(f"""
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT date_local) AS distinct_dates,
    MIN(date_local) AS start_date,
    MAX(date_local) AS end_date,
    SUM(expected_hours) AS expected_hours,
    SUM(paired_hours) AS paired_hours,
    SUM(missing_paired_hours) AS missing_hours
FROM {cfg.GOLD_SCHEMA}.demand_forecast_accuracy
"""))


# Completeness validation

display(spark.sql(f"""
SELECT
    completeness_status,
    COUNT(*) AS total_days,
    MIN(coverage_pct) AS min_coverage_pct,
    MAX(coverage_pct) AS max_coverage_pct
FROM {cfg.GOLD_SCHEMA}.demand_forecast_accuracy
GROUP BY completeness_status
"""))


# Mathematical validity

display(spark.sql(f"""
SELECT *
FROM {cfg.GOLD_SCHEMA}.demand_forecast_accuracy
WHERE mae_mwh < 0
    OR rmse_mwh < 0
    OR rmse_mwh + 0.000001 < mae_mwh
    OR mae_mwh + 0.000001 < ABS(forecast_bias_mwh)
    OR (
        paired_hours > 0
        AND (
            mae_mwh IS NULL
            OR rmse_mwh IS NULL
            OR forecast_bias_mwh IS NULL
        )
    )
"""))


# Reconciliation with daily_energy_summary

display(spark.sql(f"""
SELECT
    f.date_local,
    f.paired_actual_demand_mwh,
    e.actual_demand_mwh,
    f.paired_forecast_demand_mwh,
    e.forecast_demand_mwh

FROM {cfg.GOLD_SCHEMA}.demand_forecast_accuracy f

INNER JOIN {cfg.GOLD_SCHEMA}.daily_energy_summary e
    ON f.date_local = e.date_local

WHERE f.completeness_status = 'COMPLETE'
    AND (
        ABS(
            f.paired_actual_demand_mwh -
            e.actual_demand_mwh
        ) > 0.000001

        OR ABS(
            f.paired_forecast_demand_mwh -
            e.forecast_demand_mwh
        ) > 0.000001

        OR e.actual_demand_mwh IS NULL
        OR e.forecast_demand_mwh IS NULL
    )
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Renewables_price_analysis
# MAGIC
# MAGIC Analyze the relationship between hourly renewable electricity
# MAGIC generation and Germany/Luxembourg wholesale electricity prices.
# MAGIC
# MAGIC - Hourly renewable and non-renewable generation
# MAGIC - Nuclear structural-zero business rule
# MAGIC - Pumped storage generation
# MAGIC - Renewable generation percentage
# MAGIC - Market price classification
# MAGIC - Matched hourly coverage

# COMMAND ----------


spark.sql(f"""
CREATE OR REPLACE TEMP VIEW hourly_generation_quality AS

WITH hourly_renewable_generation AS (

    SELECT
        timestamp_ms,
        timestamp_utc,
        date_local,
        hour_local,

        COUNT(DISTINCT energy_source) AS available_sources,

        SUM(CASE WHEN energy_source = 'photovoltaics'
            THEN generation_mwh END) AS solar_mwh,

        SUM(CASE WHEN energy_source = 'onshore_wind'
            THEN generation_mwh END) AS onshore_wind_mwh,

        SUM(CASE WHEN energy_source = 'offshore_wind'
            THEN generation_mwh END) AS offshore_wind_mwh,

        CASE
            WHEN COUNT(DISTINCT energy_source) = 6
            THEN SUM(generation_mwh)
            ELSE NULL
        END AS hourly_total_renewable_generation_mwh

    FROM {cfg.SILVER_SCHEMA}.electricity_generation_renewables

    WHERE quality_status = 'PRESENT'
        AND region = 'DE'
        AND resolution = 'hour'
        AND date_local BETWEEN
            '{cfg.START_DATE}' AND '{REPORTING_END_DATE}'

    GROUP BY
        timestamp_ms,
        timestamp_utc,
        date_local,
        hour_local

),

hourly_reference AS (

    SELECT DISTINCT
        timestamp_ms,
        timestamp_utc,
        date_local,
        hour_local

    FROM {cfg.SILVER_SCHEMA}.electricity_generation_renewables

    WHERE region = 'DE'
        AND resolution = 'hour'
        AND date_local BETWEEN
            '{cfg.START_DATE}' AND '{REPORTING_END_DATE}'

),

hourly_non_nuclear AS (

    SELECT
        timestamp_ms,

        COUNT(DISTINCT energy_source) AS available_sources,

        CASE
            WHEN COUNT(DISTINCT energy_source) = 4
            THEN SUM(generation_mwh)
            ELSE NULL
        END AS non_nuclear_generation_mwh

    FROM {cfg.SILVER_SCHEMA}.electricity_generation_non_renewables

    WHERE quality_status = 'PRESENT'
        AND region = 'DE'
        AND resolution = 'hour'
        AND energy_source <> 'nuclear_energy'
        AND date_local BETWEEN
            '{cfg.START_DATE}' AND '{REPORTING_END_DATE}'

    GROUP BY timestamp_ms

),

hourly_nuclear AS (

    SELECT
        timestamp_ms,
        generation_mwh AS original_nuclear_mwh

    FROM {cfg.SILVER_SCHEMA}.electricity_generation_non_renewables

    WHERE quality_status = 'PRESENT'
        AND region = 'DE'
        AND resolution = 'hour'
        AND energy_source = 'nuclear_energy'
        AND date_local BETWEEN
            '{cfg.START_DATE}' AND '{REPORTING_END_DATE}'

),

adjusted_generation AS (

    SELECT
        r.timestamp_ms,
        r.timestamp_utc,
        r.date_local,
        r.hour_local,

        COALESCE(n.available_sources, 0) AS available_sources,

        n.non_nuclear_generation_mwh,
        a.original_nuclear_mwh,

        CASE
            WHEN r.date_local >= DATE '2023-04-16'
            THEN COALESCE(a.original_nuclear_mwh, 0)
            ELSE a.original_nuclear_mwh
        END AS adjusted_nuclear_mwh,

        CASE
            WHEN a.original_nuclear_mwh IS NOT NULL
            THEN 'SOURCE_VALUE'

            WHEN r.date_local >= DATE '2023-04-16'
            THEN 'STRUCTURAL_ZERO'

            ELSE 'MISSING_VALUE'
        END AS nuclear_quality_status

    FROM hourly_reference r

    LEFT JOIN hourly_non_nuclear n
        ON r.timestamp_ms = n.timestamp_ms

    LEFT JOIN hourly_nuclear a
        ON r.timestamp_ms = a.timestamp_ms

),

hourly_non_renewable_generation AS (

    SELECT
        *,

        non_nuclear_generation_mwh + adjusted_nuclear_mwh
            AS hourly_total_non_renewable_generation_mwh

    FROM adjusted_generation

),

hourly_pumped_storage_generation AS (

    SELECT
        timestamp_ms,

        energy_mwh AS hourly_pumped_storage_generation_mwh

    FROM {cfg.SILVER_SCHEMA}.electricity_storage

    WHERE quality_status = 'PRESENT'
        AND region = 'DE'
        AND resolution = 'hour'
        AND storage_operation = 'Generation'
        AND date_local BETWEEN
            '{cfg.START_DATE}' AND '{REPORTING_END_DATE}'

),

hourly_total_generation AS (

    SELECT
        h.timestamp_ms,
        h.timestamp_utc,
        h.date_local,
        h.hour_local,

        r.solar_mwh,
        r.onshore_wind_mwh,
        r.offshore_wind_mwh,

        r.hourly_total_renewable_generation_mwh,
        n.hourly_total_non_renewable_generation_mwh,
        p.hourly_pumped_storage_generation_mwh,

        n.nuclear_quality_status,

        COALESCE(r.available_sources, 0)
            AS available_renewable_sources,

        COALESCE(n.available_sources, 0)
            AS available_non_nuclear_sources,

        (
            r.hourly_total_renewable_generation_mwh +
            n.hourly_total_non_renewable_generation_mwh +
            p.hourly_pumped_storage_generation_mwh
        ) AS hourly_total_generation_mwh

    FROM hourly_reference h

    LEFT JOIN hourly_renewable_generation r
        ON h.timestamp_ms = r.timestamp_ms

    LEFT JOIN hourly_non_renewable_generation n
        ON h.timestamp_ms = n.timestamp_ms

    LEFT JOIN hourly_pumped_storage_generation p
        ON h.timestamp_ms = p.timestamp_ms

)

SELECT
    *,

    hourly_total_renewable_generation_mwh /
        NULLIF(hourly_total_generation_mwh, 0) * 100
        AS renewable_share_pct

FROM hourly_total_generation
""")

print("hourly_generation_quality created successfully!")


# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW hourly_generation_price_pairs AS

WITH hourly_market_prices AS (

    SELECT
        timestamp_ms,
        price_eur_mwh

    FROM {cfg.SILVER_SCHEMA}.market_prices

    WHERE filter_id = '4169'
        AND resolution = 'hour'
        AND region = 'DE'
        AND quality_status = 'PRESENT'
        AND date_local BETWEEN
            '{cfg.START_DATE}' AND '{REPORTING_END_DATE}'

)

SELECT
    g.*,

    p.price_eur_mwh,

    CASE
        WHEN p.price_eur_mwh < 0 THEN 'Negative'
        WHEN p.price_eur_mwh = 0 THEN 'Zero'
        WHEN p.price_eur_mwh > 0 THEN 'Positive'
    END AS price_category

FROM hourly_generation_quality g

INNER JOIN hourly_market_prices p
    ON g.timestamp_ms = p.timestamp_ms

WHERE g.renewable_share_pct IS NOT NULL
    AND p.price_eur_mwh IS NOT NULL
""")

print("hourly_generation_price_pairs created successfully!")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {cfg.GOLD_SCHEMA}.renewables_price_analysis

USING DELTA AS

SELECT *
FROM hourly_generation_price_pairs
""")

print("renewables_price_analysis created successfully!")

# COMMAND ----------

# Hourly generation completeness

display(spark.sql("""
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT timestamp_ms) AS distinct_timestamps,
    COUNT(DISTINCT date_local) AS distinct_dates,

    COUNT_IF(hourly_total_generation_mwh IS NULL)
        AS missing_generation_hours,

    COUNT_IF(renewable_share_pct IS NULL)
        AS missing_renewable_share_hours,

    MIN(available_renewable_sources)
        AS min_renewable_sources,

    MIN(available_non_nuclear_sources)
        AS min_non_nuclear_sources

FROM hourly_generation_quality
"""))


# Nuclear business rule

display(spark.sql("""
SELECT
    nuclear_quality_status,
    COUNT(*) AS total_hours
FROM hourly_generation_quality
GROUP BY nuclear_quality_status
"""))


# Market price completeness

display(spark.sql(f"""
SELECT
    quality_status,
    COUNT(*) AS total_records,
    COUNT(DISTINCT timestamp_ms) AS distinct_timestamps

FROM {cfg.SILVER_SCHEMA}.market_prices

WHERE filter_id = '4169'
    AND region = 'DE'
    AND resolution = 'hour'
    AND date_local BETWEEN
        '{cfg.START_DATE}' AND '{REPORTING_END_DATE}'

GROUP BY quality_status
"""))


# Persisted table count and uniqueness

display(spark.sql(f"""
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT timestamp_ms) AS distinct_timestamps,

    COUNT(*) - COUNT(DISTINCT timestamp_ms)
        AS duplicate_records,

    COUNT(DISTINCT date_local) AS distinct_dates,
    MIN(date_local) AS start_date,
    MAX(date_local) AS end_date

FROM {cfg.GOLD_SCHEMA}.renewables_price_analysis
"""))


# Overall matched coverage

display(spark.sql(f"""
WITH expected AS (

    SELECT SUM(expected_hours) AS expected_hours
    FROM reporting_calendar

),

matched AS (

    SELECT COUNT(DISTINCT timestamp_ms) AS matched_hours
    FROM {cfg.GOLD_SCHEMA}.renewables_price_analysis

)

SELECT
    e.expected_hours,
    m.matched_hours,

    e.expected_hours - m.matched_hours AS missing_hours,

    ROUND(
        m.matched_hours * 100.0 /
        e.expected_hours,
        2
    ) AS coverage_pct

FROM expected e
CROSS JOIN matched m
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create market_price_comparison
# MAGIC
# MAGIC Compare daily wholesale electricity prices across:
# MAGIC - Germany/Luxembourg
# MAGIC - France
# MAGIC - Italy North
# MAGIC - Netherlands
# MAGIC
# MAGIC Calculate daily price statistics, negative price frequency,
# MAGIC price variability and data completeness.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {cfg.GOLD_SCHEMA}.market_price_comparison
USING DELTA AS

WITH daily_prices AS (

    SELECT
        date_local,
        market_zone,

        AVG(price_eur_mwh) AS avg_price_eur_mwh,
        MIN(price_eur_mwh) AS min_price_eur_mwh,
        MAX(price_eur_mwh) AS max_price_eur_mwh,

        STDDEV_POP(price_eur_mwh) AS price_stddev,

        MAX(price_eur_mwh) - MIN(price_eur_mwh)
            AS price_range_eur_mwh,

        COUNT_IF(price_eur_mwh < 0)
            AS negative_price_hours,

        COUNT(DISTINCT timestamp_ms)
            AS available_hours

    FROM {cfg.SILVER_SCHEMA}.market_prices

    WHERE quality_status = 'PRESENT'
        AND region = 'DE'
        AND resolution = 'hour'
        AND date_local BETWEEN
            '{cfg.START_DATE}' AND '{REPORTING_END_DATE}'

    GROUP BY date_local, market_zone

),

market_zones AS (

    SELECT *
    FROM VALUES
        ('Germany/Luxembourg'),
        ('France'),
        ('Italy North'),
        ('Netherlands')
    AS markets(market_zone)

)

SELECT
    c.date_local,
    m.market_zone,

    d.avg_price_eur_mwh,
    d.min_price_eur_mwh,
    d.max_price_eur_mwh,
    d.price_stddev,
    d.price_range_eur_mwh,
    d.negative_price_hours,

    ROUND(
        d.negative_price_hours * 100.0 /
        NULLIF(d.available_hours, 0), 2
    ) AS negative_price_pct,

    c.expected_hours,

    COALESCE(d.available_hours, 0) AS available_hours,

    c.expected_hours - COALESCE(d.available_hours, 0)
        AS missing_hours,

    ROUND(
        COALESCE(d.available_hours, 0) * 100.0 /
        c.expected_hours, 2
    ) AS coverage_pct,

    CASE
        WHEN d.available_hours = c.expected_hours
            THEN 'COMPLETE'

        WHEN COALESCE(d.available_hours, 0) = 0
            THEN 'UNAVAILABLE'

        ELSE 'INCOMPLETE'
    END AS completeness_status

FROM {cfg.GOLD_SCHEMA}.daily_energy_summary c

CROSS JOIN market_zones m

LEFT JOIN daily_prices d
    ON c.date_local = d.date_local
    AND m.market_zone = d.market_zone
""")

print("market_price_comparison created successfully!")

# COMMAND ----------

# Row count, uniqueness and hourly coverage

display(spark.sql(f"""
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT date_local) AS distinct_dates,
    COUNT(DISTINCT market_zone) AS distinct_markets,
    COUNT(DISTINCT date_local, market_zone) AS unique_records,
    SUM(expected_hours) AS expected_hours,
    SUM(available_hours) AS available_hours,
    SUM(missing_hours) AS missing_hours
FROM {cfg.GOLD_SCHEMA}.market_price_comparison
"""))


# Completeness assessment

display(spark.sql(f"""
SELECT
    market_zone,
    completeness_status,
    COUNT(*) AS total_days,
    SUM(missing_hours) AS missing_hours
FROM {cfg.GOLD_SCHEMA}.market_price_comparison
GROUP BY market_zone, completeness_status
ORDER BY market_zone, completeness_status
"""))


# Mathematical validity

display(spark.sql(f"""
SELECT *
FROM {cfg.GOLD_SCHEMA}.market_price_comparison
WHERE min_price_eur_mwh > avg_price_eur_mwh
    OR avg_price_eur_mwh > max_price_eur_mwh
    OR price_stddev < 0
    OR price_range_eur_mwh < 0
    OR negative_price_pct < 0
    OR negative_price_pct > 100
    OR negative_price_hours > available_hours
    OR available_hours > expected_hours
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Automated Gold Data Quality Validation
# MAGIC
# MAGIC Validate all four Gold tables for:
# MAGIC - Expected record counts
# MAGIC - Primary key uniqueness
# MAGIC - Null keys
# MAGIC - Mathematical correctness
# MAGIC - Matched hourly coverage
# MAGIC
# MAGIC Raise an exception if any critical validation fails.

# COMMAND ----------

from pyspark.sql import functions as F

# Calculate expected counts dynamically

calendar_df = spark.table("reporting_calendar")

expected_days = calendar_df.count()

expected_hours = (
    calendar_df
    .agg(F.sum("expected_hours"))
    .first()[0]
)

expected_matched_hours = spark.table(
    "hourly_generation_price_pairs"
).count()

# Expected record counts for each Gold table

expected_rows = {
    "daily_energy_summary": expected_days,
    "demand_forecast_accuracy": expected_days,
    "renewables_price_analysis": expected_matched_hours,
    "market_price_comparison": expected_days * 4
}

# Define the unique key of each table

table_keys = {
    "daily_energy_summary": ["date_local"],
    "demand_forecast_accuracy": ["date_local"],
    "renewables_price_analysis": ["timestamp_ms"],
    "market_price_comparison": ["date_local", "market_zone"]
}

assert expected_days > 0, "Reporting calendar is empty"

assert expected_matched_hours > 0, "No matched generation-price records"

# Validate each table

for table_name, keys in table_keys.items():

    df = spark.table(f"{cfg.GOLD_SCHEMA}.{table_name}")

    actual_count = df.count()

    expected_count = expected_rows[table_name]

    duplicate_keys = (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    null_keys = df.filter(
        " OR ".join(f"{key} IS NULL" for key in keys)
    ).count()

    print(f"\nTable: {table_name}")
    print(f"Expected records: {expected_count}")
    print(f"Actual records: {actual_count}")
    print(f"Duplicate keys: {duplicate_keys}")
    print(f"Null keys: {null_keys}")

    assert actual_count == expected_count, (
        f"Row count mismatch in {table_name}"
    )

    assert duplicate_keys == 0, (
        f"Duplicate keys found in {table_name}"
    )

    assert null_keys == 0, (
        f"Null keys found in {table_name}"
    )

    print("PASSED")

print("\nAll Gold structural validations passed!")

# COMMAND ----------

# Mathematical Validation

validation_rules = {

    "daily_energy_summary": """
        renewable_share_pct < 0
        OR renewable_share_pct > 100
        OR (
            total_generation_mwh > 0
            AND renewable_share_pct IS NULL
        )
        OR available_demand_hours > expected_hours
    """,

    "demand_forecast_accuracy": """
        mae_mwh < 0
        OR rmse_mwh < 0
        OR rmse_mwh + 0.000001 < mae_mwh
        OR mae_mwh + 0.000001 < ABS(forecast_bias_mwh)
        OR paired_hours > expected_hours
        OR (
            paired_hours > 0
            AND (
                mae_mwh IS NULL
                OR rmse_mwh IS NULL
                OR forecast_bias_mwh IS NULL
            )
        )
    """,

    "renewables_price_analysis": """
        renewable_share_pct < 0
        OR renewable_share_pct > 100
        OR renewable_share_pct IS NULL
        OR hourly_total_generation_mwh <= 0
        OR hourly_total_generation_mwh IS NULL
        OR price_eur_mwh IS NULL
        OR available_renewable_sources <> 6
        OR available_non_nuclear_sources <> 4
        OR price_category IS NULL
        OR (price_category = 'Negative' AND price_eur_mwh >= 0)
        OR (price_category = 'Zero' AND price_eur_mwh <> 0)
        OR (price_category = 'Positive' AND price_eur_mwh <= 0)
        OR price_category NOT IN ('Negative', 'Zero', 'Positive')
    """,

    "market_price_comparison": """
        min_price_eur_mwh > avg_price_eur_mwh
        OR avg_price_eur_mwh > max_price_eur_mwh
        OR price_stddev < 0
        OR price_range_eur_mwh < 0
        OR negative_price_pct < 0
        OR negative_price_pct > 100
        OR negative_price_hours > available_hours
        OR available_hours > expected_hours
    """
}

for table_name, condition in validation_rules.items():

    invalid_df = spark.sql(f"""
        SELECT *
        FROM {cfg.GOLD_SCHEMA}.{table_name}
        WHERE {condition}
    """)

    invalid_count = invalid_df.count()

    print(f"{table_name}: {invalid_count} invalid records")

    if invalid_count > 0:
        display(invalid_df.limit(20))

    assert invalid_count == 0, (
        f"Mathematical validation failed for {table_name}"
    )

print("\nAll Gold mathematical validations passed!")

# COMMAND ----------

#Final Pipeline Execution summary

print("=" * 60)
print("SMARD GOLD TRANSFORMATION SUMMARY")
print("=" * 60)

print(f"Reporting start date: {cfg.START_DATE}")
print(f"Reporting end date: {REPORTING_END_DATE}")
print(f"Expected reporting days: {expected_days}")
print(f"Expected reporting hours: {expected_hours}")

print("\nGold tables:")

for table_name in expected_rows:

    record_count = spark.table(
        f"{cfg.GOLD_SCHEMA}.{table_name}"
    ).count()

    print(f"{table_name}: {record_count:,} records")

matched_coverage = (
    expected_matched_hours / expected_hours * 100
)

print(f"\nGeneration-price matched coverage: {matched_coverage:.2f}%")

print("\nAll critical Gold validations passed.")
print("SMARD Gold transformation completed successfully!")
print("=" * 60)

# COMMAND ----------

