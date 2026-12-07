{{ config(materialized='table')}}

WITH date_bounds AS (
    SELECT
        MAX(trade_time) max_trade_time,
        MIN(trade_time) min_trade_time
     FROM {{ ref('stg_market_trades')}}
),

calendar_date_spine AS (
    SELECT
        EXPLODE(
            SEQUENCE(
                CAST(min_trade_time AS DATE),
                CAST(max_trade_time AS DATE),
                INTERVAL 1 DAY
            )
        ) calendar_date
    FROM date_bounds
),

date_attribute AS (
    SELECT
        CAST(date_format(calendar_date, 'yyyyMMdd') AS INT) date_key,
        calendar_date full_date,
        EXTRACT(day FROM calendar_date) as day_of_month,
        {{ dbt_date.day_name("calendar_date", short = false) }} day_name,
        {{ dbt_date.day_of_week("calendar_date") }} day_of_week,
        {{ dbt_date.week_of_year("calendar_date") }} week_of_year,
        {{ dbt_date.date_part("month", "calendar_date") }} month_num,
        {{ dbt_date.month_name("calendar_date", short = false) }} month_name,
        {{ dbt_date.date_part("quarter", "calendar_date") }} quarter,
        {{ dbt_date.date_part("year", "calendar_date") }} year,
        {{ dbt_date.date_part('dayofweek_iso', "calendar_date") }} IN (6,7) is_weekend
    FROM calendar_date_spine
)

SELECT
    date_key,
    full_date,
    day_of_month,
    day_name,
    day_of_week,
    week_of_year,
    month_num,
    month_name,
    quarter,
    year,
    is_weekend
FROM date_attribute
