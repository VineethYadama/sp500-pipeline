-- models/gold/fct_daily_returns.sql
-- Calculates daily % return for every stock
-- Daily return = (today's close - yesterday's close) / yesterday's close * 100

WITH stock_prices AS (
    SELECT * FROM {{ ref('stg_stocks') }}
),

with_returns AS (
    SELECT
        ticker,
        date,
        open,
        high,
        low,
        close,
        volume,

        -- Previous day's close price
        LAG(close) OVER (
            PARTITION BY ticker
            ORDER BY date
        ) AS prev_close,

        -- Daily return as a percentage
        ROUND(
            (close - LAG(close) OVER (PARTITION BY ticker ORDER BY date))
            / LAG(close) OVER (PARTITION BY ticker ORDER BY date) * 100
        , 4) AS daily_return_pct,

        -- Intraday range
        ROUND(high - low, 2) AS intraday_range,

        -- Dollar volume (how much money traded)
        ROUND(close * volume, 0) AS dollar_volume

    FROM stock_prices
)

SELECT *
FROM with_returns
WHERE prev_close IS NOT NULL  -- remove first row per ticker (no previous price)
ORDER BY ticker, date