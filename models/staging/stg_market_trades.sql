{{ config(materialized='view')}}

SELECT
    channel,
    source_timestamp,
    sequence_num,
    event_type,
    product_id,
    trade_id,
    price,
    size,
    trade_time,
    side,
    source_file,
    ingested_at
FROM {{ source('coinbase_silver', 'silver_market_trades')}}
WHERE 
    product_id IS NOT NULL
    AND trade_id IS NOT NULL
    AND price IS NOT NULL
    AND size IS NOT NULL
    AND trade_time IS NOT NULL