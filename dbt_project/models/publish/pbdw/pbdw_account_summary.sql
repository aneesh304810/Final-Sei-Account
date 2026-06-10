-- ============================================================
-- pbdw_account_summary.sql
-- Destination: PBDW
-- One row per account — all KPIs for executive dashboard.
-- ============================================================

{{ config(
    materialized='table',
    schema='BBH_PBDW',
    alias='ACCOUNT_SUMMARY',
    tags=['publish', 'pbdw']
) }}

WITH gold AS (
    SELECT * FROM {{ ref('gold_portfolio_performance') }}
),

income AS (
    SELECT
        account_id,
        SUM(CASE WHEN tx_type = 'DIVIDEND' THEN credit_amount ELSE 0 END) AS total_dividends,
        SUM(CASE WHEN tx_type = 'INTEREST' THEN credit_amount ELSE 0 END) AS total_interest,
        SUM(CASE WHEN tx_type = 'MANAGEMENT_FEE' THEN debit_amount ELSE 0 END) AS total_fees,
        COUNT(DISTINCT ticker)                                              AS unique_securities,
        COUNT(DISTINCT tx_date)                                             AS active_trading_days
    FROM {{ ref('silver_transactions_conformed') }}
    GROUP BY account_id
)

SELECT
    g.account_id,
    g.account_name,
    g.currency,
    g.status                            AS account_status,
    g.benchmark,
    CURRENT_DATE                        AS snapshot_date,

    -- NAV & performance
    g.current_nav,
    g.nav_date,
    g.ytd_return_pct,
    g.benchmark_return_pct,

    -- Transaction activity
    g.total_transactions,
    g.settled_count,
    g.first_tx_date,
    g.last_tx_date,
    COALESCE(i.active_trading_days, 0)  AS active_trading_days,
    COALESCE(i.unique_securities, 0)    AS unique_securities,

    -- Cash flow
    g.total_purchased,
    g.total_redeemed,
    g.net_cash_flow,

    -- Income & costs
    COALESCE(i.total_dividends, 0)      AS total_dividends,
    COALESCE(i.total_interest, 0)       AS total_interest,
    COALESCE(g.total_fees, 0)           AS total_fees,
    g.fee_ratio_pct,
    g.dividend_yield_pct,
    COALESCE(i.total_dividends, 0)
      + COALESCE(i.total_interest, 0)   AS total_income,

    -- Data quality
    g.cusip_missing_count,
    CASE WHEN g.cusip_missing_count > 0 THEN 1 ELSE 0 END
                                        AS has_data_quality_issues,
    g.excluded_from_gold,

    -- PBDW audit
    'SEI_SWP'                           AS data_source,
    CURRENT_TIMESTAMP                   AS pbdw_loaded_at

FROM gold g
LEFT JOIN income i ON g.account_id = i.account_id
