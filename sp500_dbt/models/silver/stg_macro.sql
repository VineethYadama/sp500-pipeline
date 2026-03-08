-- models/silver/stg_macro.sql
-- Reads macro Parquet file and unpivots columns into rows

WITH raw_macro AS (
    SELECT *
    FROM read_parquet(
        '/Users/vineetharjun/sp500_pipeline/data/bronze/macro/macro_combined.parquet'
    )
),

unpivoted AS (
    -- Convert wide format (one column per series) to long format (one row per series)
    SELECT date, 'fedfunds'        AS series_id, fedfunds        AS value FROM raw_macro WHERE fedfunds IS NOT NULL
    UNION ALL
    SELECT date, 'cpiaucsl'        AS series_id, cpiaucsl        AS value FROM raw_macro WHERE cpiaucsl IS NOT NULL
    UNION ALL
    SELECT date, 'unrate'          AS series_id, unrate          AS value FROM raw_macro WHERE unrate IS NOT NULL
    UNION ALL
    SELECT date, 'a191rl1q225sbea' AS series_id, a191rl1q225sbea AS value FROM raw_macro WHERE a191rl1q225sbea IS NOT NULL
    UNION ALL
    SELECT date, 'gs10'            AS series_id, gs10            AS value FROM raw_macro WHERE gs10 IS NOT NULL
    UNION ALL
    SELECT date, 'vixcls'          AS series_id, vixcls          AS value FROM raw_macro WHERE vixcls IS NOT NULL
    UNION ALL
    SELECT date, 'm2sl'            AS series_id, m2sl            AS value FROM raw_macro WHERE m2sl IS NOT NULL
),

cleaned AS (
    SELECT
        CAST(date AS DATE)              AS date,
        series_id,
        ROUND(CAST(value AS DOUBLE), 4) AS value
    FROM unpivoted
    WHERE date IS NOT NULL
)

SELECT * FROM cleaned
ORDER BY series_id, date