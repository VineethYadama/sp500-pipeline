-- models/gold/fct_volatility.sql
-- Calculates 30-day rolling volatility for every stock
-- Volatility = standard deviation of daily returns over 30 days
-- Higher volatility = more risky/unpredictable stock

WITH daily_returns AS (
    SELECT * FROM {{ ref('fct_daily_returns') }}
),

volatility AS (
    SELECT
        ticker,
        date,
        close,
        daily_return_pct,

        -- 30-day rolling average return
        ROUND(AVG(daily_return_pct) OVER (
            PARTITION BY ticker
            ORDER BY date
            ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
        ), 4) AS avg_return_30d,

        -- 30-day rolling volatility (standard deviation)
        ROUND(STDDEV(daily_return_pct) OVER (
            PARTITION BY ticker
            ORDER BY date
            ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
        ), 4) AS volatility_30d,

        -- 7-day rolling volatility (short term)
        ROUND(STDDEV(daily_return_pct) OVER (
            PARTITION BY ticker
            ORDER BY date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ), 4) AS volatility_7d,

        -- Count of trading days in the window
        COUNT(*) OVER (
            PARTITION BY ticker
            ORDER BY date
            ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
        ) AS trading_days_in_window

    FROM daily_returns
)

SELECT *
FROM volatility
WHERE trading_days_in_window = 30  -- only show full 30-day windows
ORDER BY ticker, date