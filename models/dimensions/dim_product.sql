{{ config(materialized='table')}}

WITH distinct_products AS (
    SELECT
        product_id
    FROM {{ ref('stg_market_trades')}}
    WHERE product_id IS NOT NULL
),

product_attributes AS (
    SELECT DISTINCT
        product_id,
        SPLIT_PART(product_id, '-', 1) AS base_currency,
        SPLIT_PART(product_id, '-', 2) AS quote_currency
    FROM distinct_products
)

SELECT
    CAST(CONV(SUBSTRING(SHA2(product_id, 256), 1, 15), 16, 10) AS BIGINT) AS product_key,
    product_id,
    base_currency,
    quote_currency
FROM product_attributes    