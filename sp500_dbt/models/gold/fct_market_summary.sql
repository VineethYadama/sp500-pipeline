-- models/gold/fct_market_summary.sql
-- Daily S&P 500 market-wide summary
-- One row per day showing overall market health

WITH daily_returns AS (
    SELECT * FROM {{ ref('fct_daily_returns') }}
),

market_summary AS (
    SELECT
        date,

        -- How many stocks traded that day
        COUNT(DISTINCT ticker) AS total_stocks,

        -- Market breadth (how many stocks went up vs down)
        COUNT(CASE WHEN daily_return_pct > 0 THEN 1 END) AS stocks_up,
        COUNT(CASE WHEN daily_return_pct < 0 THEN 1 END) AS stocks_down,
        COUNT(CASE WHEN daily_return_pct = 0 THEN 1 END) AS stocks_flat,

        -- Average return across all stocks
        ROUND(AVG(daily_return_pct), 4)    AS avg_return_pct,
        ROUND(MEDIAN(daily_return_pct), 4) AS median_return_pct,

        -- Best and worst performers
        ROUND(MAX(daily_return_pct), 4) AS best_return_pct,
        ROUND(MIN(daily_return_pct), 4) AS worst_return_pct,

        -- Total market dollar volume
        ROUND(SUM(dollar_volume), 0) AS total_dollar_volume,

        -- Market sentiment score (-1 to 1)
        ROUND(
            (COUNT(CASE WHEN daily_return_pct > 0 THEN 1 END) -
             COUNT(CASE WHEN daily_return_pct < 0 THEN 1 END))
            / CAST(COUNT(DISTINCT ticker) AS DOUBLE)
        , 4) AS market_sentiment

    FROM daily_returns
    GROUP BY date
)

SELECT *
FROM market_summary
ORDER BY date DESC