-- ============================================================
-- pbdw_portfolio_positions.sql
-- Destination: PBDW
-- Oracle-compatible: CURRENT_DATE (no parens), 1/0 flags,
--   GRANT syntax without ROLE keyword.
-- ============================================================

{{ config(
    materialized='table',
    schema='BBH_PBDW',
    alias='PORTFOLIO_POSITIONS',
    tags=['publish', 'pbdw'],
    post_hook=["GRANT SELECT ON {{ this }} TO PBDW_READER_ROLE"]
) }}

WITH gold AS (
    SELECT * FROM {{ ref('gold_portfolio_performance') }}
),

transactions AS (
    SELECT * FROM {{ ref('silver_transactions_conformed') }}
    WHERE tx_type IN ('PURCHASE', 'REDEMPTION')
),

position_grain AS (
    SELECT
        t.account_id,
        t.ticker,
        t.isin,
        t.cusip,
        t.security_name,
        t.asset_class,
        SUM(CASE WHEN t.tx_type = 'PURCHASE'   THEN t.units         ELSE 0 END)
      - SUM(CASE WHEN t.tx_type = 'REDEMPTION' THEN t.units         ELSE 0 END)  AS net_units,
        SUM(CASE WHEN t.tx_type = 'PURCHASE'   THEN t.debit_amount  ELSE 0 END)
      - SUM(CASE WHEN t.tx_type = 'REDEMPTION' THEN t.credit_amount ELSE 0 END)  AS cost_basis_usd,
        MAX(t.price_local)                                                        AS last_price,
        MAX(t.tx_date)                                                            AS last_tx_date,
        COUNT(*)                                                                  AS tx_count
    FROM transactions t
    GROUP BY
        t.account_id, t.ticker, t.isin, t.cusip,
        t.security_name, t.asset_class
),

enriched AS (
    SELECT
        p.account_id,
        g.account_name,
        g.currency,
        g.status                                    AS account_status,
        p.ticker,
        p.isin,
        p.cusip,
        p.security_name,
        p.asset_class,
        CURRENT_DATE                                AS position_date,

        p.net_units,
        p.last_price,
        p.net_units * p.last_price                  AS market_value_usd,
        p.cost_basis_usd,
        (p.net_units * p.last_price) - p.cost_basis_usd AS unrealized_pnl_usd,

        CASE
            WHEN p.cost_basis_usd <> 0
            THEN ROUND(
                ((p.net_units * p.last_price) - p.cost_basis_usd)
                / ABS(p.cost_basis_usd) * 100, 4)
            ELSE NULL
        END                                         AS unrealized_pnl_pct,

        ROUND(
            (p.net_units * p.last_price)
            / NULLIF(g.current_nav, 0) * 100, 4
        )                                           AS weight_pct,

        g.current_nav,
        g.nav_date,
        g.ytd_return_pct,
        g.benchmark,
        g.total_fees,
        g.fee_ratio_pct,
        g.total_dividends,
        g.dividend_yield_pct,

        p.tx_count,
        p.last_tx_date,

        'SEI_SWP'                                   AS data_source,
        'GOLD_PORTFOLIO_PERFORMANCE'                AS source_model,
        CURRENT_TIMESTAMP                           AS pbdw_loaded_at,
        '{{ invocation_id }}'                       AS dbt_invocation_id

    FROM position_grain p
    LEFT JOIN gold g ON p.account_id = g.account_id
    WHERE g.current_nav IS NOT NULL
)

SELECT * FROM enriched
