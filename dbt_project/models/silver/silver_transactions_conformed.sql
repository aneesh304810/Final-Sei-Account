-- ============================================================
-- silver_transactions_conformed.sql
-- Oracle-compatible:
--   TRUE/FALSE → 1/0
--   DATE literal → TO_DATE()
-- ============================================================

{{ config(
    materialized='incremental',
    unique_key='tx_id',
    incremental_strategy='delete+insert',
    tags=['silver', 'accounting']
) }}

WITH bronze AS (
    SELECT * FROM {{ ref('bronze_sei_transactions') }}
    WHERE tx_status_raw = 'SETTLED'
      AND (error_code_raw IS NULL OR error_code_raw = '')
),

type_map AS (
    SELECT
        sei_type_code,
        canonical_type,
        accounting_leg,
        gl_category
    FROM {{ ref('seed_transaction_type_map') }}
),

security_master AS (
    SELECT
        ticker,
        isin,
        cusip,
        security_name,
        asset_class,
        sector
    FROM {{ ref('seed_security_master') }}
),

conformed AS (
    SELECT
        b.tx_id,
        b.account_id,
        CAST(b.tx_date_raw AS DATE)     AS tx_date,
        b.tx_type_raw,
        COALESCE(m.canonical_type, b.tx_type_raw)   AS tx_type,
        COALESCE(m.accounting_leg, 'DEBIT')          AS accounting_leg,
        COALESCE(m.gl_category, 'OTHER')             AS gl_category,
        b.security_ticker_raw           AS ticker,
        s.isin,
        s.cusip,
        s.security_name,
        s.asset_class,
        b.units_raw                     AS units,
        b.price_raw                     AS price_local,
        b.amount_raw                    AS amount_usd,

        -- Double-entry accounting
        CASE WHEN COALESCE(m.accounting_leg,'DEBIT') = 'DEBIT'
             THEN ABS(b.amount_raw) ELSE 0
        END                             AS debit_amount,

        CASE WHEN COALESCE(m.accounting_leg,'DEBIT') = 'CREDIT'
             THEN ABS(b.amount_raw) ELSE 0
        END                             AS credit_amount,

        -- Data quality flags (Oracle: 1/0 instead of TRUE/FALSE)
        CASE WHEN s.cusip IS NULL THEN 1 ELSE 0 END     AS is_cusip_missing,
        CASE WHEN b.price_raw = 0
              AND b.tx_type_raw NOT IN ('DIV','FEE','INT','ACRL')
             THEN 1 ELSE 0 END                           AS is_price_zero,

        b._ingested_at,
        b._dbt_run_at,
        CURRENT_TIMESTAMP               AS _conformed_at

    FROM bronze b
    LEFT JOIN type_map      m ON b.tx_type_raw = m.sei_type_code
    LEFT JOIN security_master s ON b.security_ticker_raw = s.ticker
)

SELECT * FROM conformed

{% if is_incremental() %}
WHERE tx_date >= (
    SELECT COALESCE(
        MAX(tx_date),
        TO_DATE('2000-01-01', 'YYYY-MM-DD')
    )
    FROM {{ this }}
)
{% endif %}
