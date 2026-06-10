-- ============================================================
-- imdw_transaction_detail.sql
-- Destination: IMDW
-- Format:      Full transaction grain — every settled transaction
--              enriched with security master and account context
--              Normalized: no denormalized account KPIs
-- Consumers:   Trade analytics, reconciliation, compliance feeds
-- Grain:       tx_id (one row per transaction)
-- ============================================================

{{ config(
    materialized='incremental',
    unique_key='tx_id',
    incremental_strategy='merge',
    schema='BBH_IMDW',
    alias='TRANSACTION_DETAIL',
    tags=['publish', 'imdw'],
    post_hook=[
        "GRANT SELECT ON {{ this }} TO IMDW_READER_ROLE"
    ]
) }}

WITH silver AS (
    SELECT * FROM {{ ref('silver_transactions_conformed') }}

    {% if is_incremental() %}
    WHERE tx_date >= (SELECT MAX(tx_date) FROM {{ this }})
    {% endif %}
),

sec_master AS (
    SELECT * FROM {{ ref('seed_security_master') }}
),

accounts AS (
    SELECT * FROM {{ ref('seed_accounts') }}
)

SELECT
    -- ── Transaction identifiers ───────────────────────────────
    s.tx_id,
    s.account_id,
    a.account_name,
    a.account_type,
    a.risk_tier,

    -- ── Transaction detail ────────────────────────────────────
    s.tx_date,
    s.tx_type_raw                       AS sei_tx_type,
    s.tx_type                           AS canonical_tx_type,
    s.accounting_leg,
    s.gl_category,

    -- ── Instrument ────────────────────────────────────────────
    s.ticker,
    sm.isin,
    sm.cusip,
    sm.sedol,
    sm.security_name,
    sm.asset_class,
    sm.sector,
    sm.exchange,
    sm.country,

    -- ── Amounts ──────────────────────────────────────────────
    s.units,
    s.price_local,
    s.amount_usd,
    s.debit_amount,
    s.credit_amount,
    'USD'                               AS settlement_currency,

    -- ── Data quality ─────────────────────────────────────────
    s.is_cusip_missing,
    s.is_price_zero,

    -- ── IMDW-specific derived fields ─────────────────────────
    CASE
        WHEN s.units > 0 AND s.price_local > 0
        THEN ROUND(s.amount_usd / s.units, 6)
        ELSE NULL
    END                                 AS effective_unit_price,

    CASE
        WHEN s.tx_type = 'PURCHASE'  THEN 'LONG_OPEN'
        WHEN s.tx_type = 'REDEMPTION' THEN 'LONG_CLOSE'
        WHEN s.tx_type = 'DIVIDEND'  THEN 'INCOME'
        WHEN s.tx_type = 'INTEREST'  THEN 'INCOME'
        ELSE 'OTHER'
    END                                 AS position_effect,

    -- ── Audit ─────────────────────────────────────────────────
    s._ingested_at,
    s._conformed_at,
    'SEI_SWP'                           AS data_source,
    CURRENT_TIMESTAMP                 AS imdw_loaded_at,
    '{{ invocation_id }}'               AS dbt_invocation_id

FROM silver s
LEFT JOIN sec_master sm ON s.ticker = sm.ticker
LEFT JOIN accounts   a  ON s.account_id = a.account_id
