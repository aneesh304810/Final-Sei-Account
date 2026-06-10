-- ============================================================
-- stg_sei_nav.sql
-- Staging: presents seed_nav_history as the sei_raw source.
-- Oracle-compatible: no empty-string check on numeric column.
-- ============================================================

{{ config(
    materialized='view',
    schema='sei_staging',
    tags=['staging']
) }}

SELECT
    account_id,
    nav_date,
    CAST(nav_usd           AS FLOAT) AS nav,
    CAST(shares_outstanding AS FLOAT) AS shares_outstanding,
    CAST(nav_per_share     AS FLOAT) AS nav_per_share,
    benchmark,
    CAST(benchmark_return_pct  AS FLOAT) AS benchmark_return_pct,
    CAST(portfolio_return_pct  AS FLOAT) AS portfolio_return_pct,
    CAST(ytd_return_pct        AS FLOAT) AS ytd_return_pct,
    CAST(inception_return_pct  AS FLOAT) AS inception_return_pct,
    CAST(cash_balance_usd      AS FLOAT) AS cash_balance_usd,
    CAST(accrued_income_usd    AS FLOAT) AS accrued_income_usd,
    data_source,
    is_official
FROM {{ ref('seed_nav_history') }}
WHERE nav_usd IS NOT NULL
