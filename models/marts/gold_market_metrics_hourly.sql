{{ config( materialized = 'table')}}

SELECT
    product_key,
    date_key,
    {{ dbt.date_trunc('hour', 'trade_time') }} hour_start_utc,
    COUNT(*) total_trade_count,
    SUM(size) total_size,
    SUM(trade_value) total_trade_value,
    AVG(price) avg_trade_price,
    total_trade_value / total_size vwap,
    MAX(price) high_price,
    MIN(price) low_price,
    SUM(CASE WHEN side = 'BUY' THEN size ELSE 0 END) buy_volume,
    SUM(CASE WHEN side = 'SELL' THEN size ELSE 0 END) sell_volume
FROM {{ ref('fact_market_trades')}}
GROUP BY 1, 2, 3