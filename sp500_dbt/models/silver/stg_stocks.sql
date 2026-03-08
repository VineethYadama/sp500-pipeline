-- models/silver/stg_stocks.sql
-- Reads raw Parquet files from Bronze layer and cleans them up
-- This is our first transformation: Bronze → Silver

WITH raw_stocks AS (
    SELECT *
    FROM read_parquet(
        '/Users/vineetharjun/sp500_pipeline/data/bronze/stocks/*/data.parquet'
    )
),

cleaned AS (
    SELECT
        -- Identifiers
        ticker,
        CAST(date AS DATE) AS date,

        -- Price columns rounded to 2 decimal places
        ROUND(CAST(open AS DOUBLE), 2)  AS open,
        ROUND(CAST(high AS DOUBLE), 2)  AS high,
        ROUND(CAST(low AS DOUBLE), 2)   AS low,
        ROUND(CAST(close AS DOUBLE), 2) AS close,

        -- Volume as integer
        CAST(volume AS BIGINT) AS volume,

        -- Data quality flags
        CASE WHEN close > 0 THEN true ELSE false END AS is_valid_price,
        CASE WHEN high >= low THEN true ELSE false END AS is_valid_ohlc

    FROM raw_stocks
    WHERE
        close > 0          -- remove zero/negative prices
        AND volume >= 0    -- remove negative volume
        AND ticker IS NOT NULL
),

deduplicated AS (
    -- Remove any duplicate ticker/date combinations
    SELECT *
    FROM cleaned
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY ticker, date
        ORDER BY close DESC
    ) = 1
)

SELECT * FROM deduplicated
ORDER BY ticker, date