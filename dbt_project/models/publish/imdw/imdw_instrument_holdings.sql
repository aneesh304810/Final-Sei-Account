-- ============================================================
-- imdw_instrument_holdings.sql
-- Destination: IMDW (Instrument & Market Data Warehouse)
-- Format:      Normalized instrument-centric view — one row per
--              instrument held across all accounts
--              Joins security master for full reference data
-- Consumers:   Risk systems, instrument analytics, IBOR
-- Grain:       ticker + holding_date (cross-account aggregation)
-- ============================================================

{{ config(
    materialized='table',
    schema='BBH_IMDW',
    alias='INSTRUMENT_HOLDINGS',
    tags=['publish', 'imdw'],
    post_hook=[
        "GRANT SELECT ON {{ this }} TO IMDW_READER_ROLE"
    ]
) }}

WITH silver AS (
    SELECT * FROM {{ ref('silver_transactions_conformed') }}
    WHERE tx_type IN ('PURCHASE', 'REDEMPTION')
      AND ticker <> 'CASH'
),

sec_master AS (
    SELECT * FROM {{ ref('seed_security_master') }}
),

-- Net units per account + instrument
account_positions AS (
    SELECT
        account_id,
        ticker,
        SUM(CASE WHEN tx_type = 'PURCHASE'   THEN units ELSE 0 END)
      - SUM(CASE WHEN tx_type = 'REDEMPTION' THEN units ELSE 0 END) AS net_units,
        SUM(CASE WHEN tx_type = 'PURCHASE'   THEN debit_amount  ELSE 0 END)
      - SUM(CASE WHEN tx_type = 'REDEMPTION' THEN credit_amount ELSE 0 END) AS cost_basis,
        MAX(price_local)                    AS last_price,
        MAX(tx_date)                        AS last_activity_date,
        COUNT(DISTINCT account_id)          AS held_in_accounts
    FROM silver
    GROUP BY account_id, ticker
),

-- Cross-account instrument aggregation (IMDW is instrument-centric)
instrument_agg AS (
    SELECT
        ticker,
        SUM(net_units)                      AS total_net_units_all_accounts,
        SUM(cost_basis)                     AS total_cost_basis_all_accounts,
        SUM(net_units * last_price)         AS total_market_value_all_accounts,
        MAX(last_price)                     AS last_price,
        COUNT(DISTINCT account_id)          AS num_accounts_holding,
        MAX(last_activity_date)             AS last_activity_date
    FROM account_positions
    WHERE net_units > 0
    GROUP BY ticker
)

SELECT
    -- ── Instrument identifiers ────────────────────────────────
    ia.ticker,
    sm.isin,
    sm.cusip,
    sm.sedol,
    sm.security_name,
    sm.issuer,
    sm.asset_class,
    sm.sector,
    sm.sub_sector,
    sm.currency                         AS instrument_currency,
    sm.exchange,
    sm.country,
    sm.price_source,

    -- ── Holding snapshot ─────────────────────────────────────
    CURRENT_DATE                      AS holding_date,
    ia.num_accounts_holding,
    ia.total_net_units_all_accounts     AS total_units,
    ia.last_price                       AS price_usd,
    ia.total_market_value_all_accounts  AS market_value_usd,
    ia.total_cost_basis_all_accounts    AS cost_basis_usd,

    ia.total_market_value_all_accounts
      - ia.total_cost_basis_all_accounts AS unrealized_pnl_usd,

    ROUND(
        (ia.total_market_value_all_accounts - ia.total_cost_basis_all_accounts)
        / NULLIF(ia.total_cost_basis_all_accounts, 0) * 100
    , 4)                                AS unrealized_pnl_pct,

    ia.last_activity_date,

    -- ── IMDW-specific risk flags ──────────────────────────────
    CASE WHEN sm.cusip IS NULL  THEN 1 ELSE 0 END AS is_cusip_missing,
    CASE WHEN sm.isin  IS NULL  THEN 1 ELSE 0 END AS is_isin_missing,
    sm.price_tolerance_days,

    -- ── IMDW audit ────────────────────────────────────────────
    'SEI_SWP'                           AS data_source,
    'SILVER_TRANSACTIONS_CONFORMED'     AS source_model,
    CURRENT_TIMESTAMP                 AS imdw_loaded_at,
    '{{ invocation_id }}'               AS dbt_invocation_id

FROM instrument_agg ia
LEFT JOIN sec_master sm ON ia.ticker = sm.ticker
ORDER BY ia.total_market_value_all_accounts DESC
