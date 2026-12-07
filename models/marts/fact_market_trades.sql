{{ config(materialized = 'table')}}

SELECT
    p.product_key,
    d.date_key,
    p.product_id,
    s.trade_id,
    s.price,
    s.size,
    s.price * s.size trade_value,
    s.side,
    s.trade_time,
    s.source_timestamp,
    s.source_file,
    s.ingested_at
FROM {{ ref('stg_market_trades') }} s
INNER JOIN {{ ref('dim_product') }} p
 ON p.product_id = s.product_id
INNER JOIN {{ ref('dim_date') }} d
    ON d.full_date = CAST(s.trade_time AS DATE)

   