-- models/gold/fct_sector_performance.sql
-- Aggregates daily returns by sector
-- Shows which sectors are performing best/worst each day

WITH daily_returns AS (
    SELECT * FROM {{ ref('fct_daily_returns') }}
),

-- S&P 500 sector mapping
sector_map AS (
    SELECT * FROM (VALUES
        ('AAPL', 'Technology'), ('MSFT', 'Technology'), ('NVDA', 'Technology'),
        ('GOOGL', 'Technology'), ('GOOG', 'Technology'), ('META', 'Technology'),
        ('AVGO', 'Technology'), ('ORCL', 'Technology'), ('CRM', 'Technology'),
        ('ACN', 'Technology'), ('AMD', 'Technology'), ('TXN', 'Technology'),
        ('QCOM', 'Technology'), ('IBM', 'Technology'), ('INTU', 'Technology'),
        ('CSCO', 'Technology'), ('NOW', 'Technology'), ('AMAT', 'Technology'),
        ('ADI', 'Technology'), ('MU', 'Technology'),
        ('AMZN', 'Consumer Discretionary'), ('TSLA', 'Consumer Discretionary'),
        ('HD', 'Consumer Discretionary'), ('MCD', 'Consumer Discretionary'),
        ('NKE', 'Consumer Discretionary'), ('SBUX', 'Consumer Discretionary'),
        ('TJX', 'Consumer Discretionary'), ('BKNG', 'Consumer Discretionary'),
        ('LOW', 'Consumer Discretionary'), ('CMG', 'Consumer Discretionary'),
        ('JPM', 'Financials'), ('BAC', 'Financials'), ('WFC', 'Financials'),
        ('GS', 'Financials'), ('MS', 'Financials'), ('BLK', 'Financials'),
        ('C', 'Financials'), ('AXP', 'Financials'), ('V', 'Financials'),
        ('MA', 'Financials'),
        ('JNJ', 'Healthcare'), ('UNH', 'Healthcare'), ('LLY', 'Healthcare'),
        ('PFE', 'Healthcare'), ('ABBV', 'Healthcare'), ('MRK', 'Healthcare'),
        ('TMO', 'Healthcare'), ('ABT', 'Healthcare'), ('DHR', 'Healthcare'),
        ('BMY', 'Healthcare'),
        ('XOM', 'Energy'), ('CVX', 'Energy'), ('COP', 'Energy'),
        ('EOG', 'Energy'), ('SLB', 'Energy'), ('MPC', 'Energy'),
        ('PSX', 'Energy'), ('VLO', 'Energy'), ('OXY', 'Energy'),
        ('BKR', 'Energy'),
        ('NEE', 'Utilities'), ('DUK', 'Utilities'), ('SO', 'Utilities'),
        ('D', 'Utilities'), ('AEP', 'Utilities'), ('EXC', 'Utilities'),
        ('SRE', 'Utilities'), ('PEG', 'Utilities'), ('ED', 'Utilities'),
        ('XEL', 'Utilities'),
        ('PG', 'Consumer Staples'), ('KO', 'Consumer Staples'),
        ('PEP', 'Consumer Staples'), ('WMT', 'Consumer Staples'),
        ('COST', 'Consumer Staples'), ('PM', 'Consumer Staples'),
        ('MO', 'Consumer Staples'), ('CL', 'Consumer Staples'),
        ('MDLZ', 'Consumer Staples'), ('KHC', 'Consumer Staples'),
        ('LIN', 'Materials'), ('APD', 'Materials'), ('SHW', 'Materials'),
        ('ECL', 'Materials'), ('NEM', 'Materials'), ('FCX', 'Materials'),
        ('NUE', 'Materials'), ('VMC', 'Materials'), ('MLM', 'Materials'),
        ('ALB', 'Materials'),
        ('UNP', 'Industrials'), ('HON', 'Industrials'), ('UPS', 'Industrials'),
        ('CAT', 'Industrials'), ('DE', 'Industrials'), ('RTX', 'Industrials'),
        ('BA', 'Industrials'), ('LMT', 'Industrials'), ('GE', 'Industrials'),
        ('MMM', 'Industrials'),
        ('AMT', 'Real Estate'), ('PLD', 'Real Estate'), ('CCI', 'Real Estate'),
        ('EQIX', 'Real Estate'), ('PSA', 'Real Estate'), ('O', 'Real Estate'),
        ('SPG', 'Real Estate'), ('WELL', 'Real Estate'), ('DLR', 'Real Estate'),
        ('AVB', 'Real Estate')
    ) AS t(ticker, sector)
),

joined AS (
    SELECT
        dr.date,
        COALESCE(sm.sector, 'Other') AS sector,
        dr.ticker,
        dr.daily_return_pct,
        dr.dollar_volume
    FROM daily_returns dr
    LEFT JOIN sector_map sm ON dr.ticker = sm.ticker
),

aggregated AS (
    SELECT
        date,
        sector,
        COUNT(DISTINCT ticker)              AS num_stocks,
        ROUND(AVG(daily_return_pct), 4)     AS avg_return_pct,
        ROUND(MIN(daily_return_pct), 4)     AS min_return_pct,
        ROUND(MAX(daily_return_pct), 4)     AS max_return_pct,
        ROUND(SUM(dollar_volume), 0)        AS total_dollar_volume,
        COUNT(CASE WHEN daily_return_pct > 0 THEN 1 END) AS stocks_up,
        COUNT(CASE WHEN daily_return_pct < 0 THEN 1 END) AS stocks_down
    FROM joined
    GROUP BY date, sector
)

SELECT *
FROM aggregated
ORDER BY date DESC, avg_return_pct DESC