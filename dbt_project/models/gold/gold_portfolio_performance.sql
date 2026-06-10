-- ============================================================
-- gold_portfolio_performance.sql
-- Account-level performance aggregation for BBH reporting.
-- Oracle-compatible: 1/0 instead of TRUE/FALSE.
-- ============================================================

{{ config(
    materialized='table',
    tags=['gold', 'reporting']
) }}

WITH silver_txns AS (
    SELECT * FROM {{ ref('silver_transactions_conformed') }}
),

nav AS (
    SELECT * FROM {{ ref('stg_sei_nav') }}
    WHERE nav IS NOT NULL
),

accounts AS (
    SELECT * FROM {{ ref('stg_sei_accounts') }}
),

txn_agg AS (
    SELECT
        account_id,
        COUNT(*)                                                             AS total_transactions,
        COUNT(CASE WHEN tx_type = 'PURCHASE'                THEN 1 END)    AS buy_count,
        COUNT(CASE WHEN tx_type = 'REDEMPTION'              THEN 1 END)    AS sell_count,
        COUNT(CASE WHEN tx_type IN ('DIVIDEND','INTEREST')  THEN 1 END)    AS income_count,
        COUNT(*)                                                             AS settled_count,
        SUM(CASE WHEN tx_type = 'PURCHASE'       THEN amount_usd ELSE 0 END) AS total_purchased,
        SUM(CASE WHEN tx_type = 'REDEMPTION'     THEN amount_usd ELSE 0 END) AS total_redeemed,
        SUM(CASE WHEN tx_type = 'DIVIDEND'       THEN amount_usd ELSE 0 END) AS total_dividends,
        SUM(CASE WHEN tx_type = 'MANAGEMENT_FEE' THEN ABS(amount_usd) ELSE 0 END) AS total_fees,
        SUM(is_cusip_missing)                                                AS cusip_missing_count,
        COUNT(DISTINCT ticker)                                               AS unique_securities,
        MIN(tx_date)                                                         AS first_tx_date,
        MAX(tx_date)                                                         AS last_tx_date
    FROM silver_txns
    GROUP BY account_id
),

cash_flow AS (
    SELECT
        account_id,
        SUM(debit_amount)                       AS total_debits,
        SUM(credit_amount)                      AS total_credits,
        SUM(credit_amount) - SUM(debit_amount)  AS net_cash_flow
    FROM silver_txns
    GROUP BY account_id
),

latest_nav AS (
    SELECT
        account_id,
        nav             AS current_nav,
        nav_date,
        ytd_return_pct,
        benchmark_return_pct,
        benchmark,
        cash_balance_usd
    FROM (
        SELECT n.*,
            ROW_NUMBER() OVER (PARTITION BY account_id ORDER BY nav_date DESC) AS rn
        FROM nav n
    ) ranked
    WHERE rn = 1
)

SELECT
    a.account_id,
    a.account_name,
    a.currency,
    a.status,
    a.risk_tier,

    n.current_nav,
    n.nav_date,
    n.ytd_return_pct,
    n.benchmark_return_pct,
    n.benchmark,
    n.cash_balance_usd,

    COALESCE(t.total_transactions, 0)   AS total_transactions,
    COALESCE(t.settled_count, 0)        AS settled_count,
    COALESCE(t.buy_count, 0)            AS buy_count,
    COALESCE(t.sell_count, 0)           AS sell_count,
    COALESCE(t.income_count, 0)         AS income_count,
    COALESCE(t.total_purchased, 0)      AS total_purchased,
    COALESCE(t.total_redeemed, 0)       AS total_redeemed,
    COALESCE(t.total_dividends, 0)      AS total_dividends,
    COALESCE(t.total_fees, 0)           AS total_fees,
    COALESCE(t.unique_securities, 0)    AS unique_securities,
    COALESCE(t.cusip_missing_count, 0)  AS cusip_missing_count,
    t.first_tx_date,
    t.last_tx_date,

    COALESCE(cf.total_debits, 0)        AS total_debits,
    COALESCE(cf.total_credits, 0)       AS total_credits,
    COALESCE(cf.net_cash_flow, 0)       AS net_cash_flow,

    CASE
        WHEN n.current_nav IS NOT NULL AND n.current_nav > 0
        THEN ROUND(COALESCE(t.total_fees, 0) / n.current_nav * 100, 4)
        ELSE NULL
    END                                 AS fee_ratio_pct,

    CASE
        WHEN n.current_nav IS NOT NULL AND n.current_nav > 0
        THEN ROUND(COALESCE(t.total_dividends, 0) / n.current_nav * 100, 4)
        ELSE NULL
    END                                 AS dividend_yield_pct,

    -- Oracle: 1/0 instead of TRUE/FALSE
    CASE WHEN n.current_nav IS NULL THEN 1 ELSE 0 END AS excluded_from_gold,

    'BBH_TRANSFORMER_V2'                AS transformer_version,
    CURRENT_TIMESTAMP                   AS _gold_computed_at

FROM accounts a
LEFT JOIN latest_nav  n  ON a.account_id = n.account_id
LEFT JOIN txn_agg     t  ON a.account_id = t.account_id
LEFT JOIN cash_flow   cf ON a.account_id = cf.account_id
