-- ============================================================
-- pbdw_accounting_journal.sql
-- Destination: PBDW
-- Format:      Double-entry accounting journal — one debit row
--              and one credit row per transaction (GL ready)
-- Consumers:   Finance/accounting teams, GL reconciliation
-- Grain:       tx_id + journal_line_num (1=debit, 2=credit)
-- ============================================================

{{ config(
    materialized='table',
    schema='BBH_PBDW',
    alias='ACCOUNTING_JOURNAL',
    tags=['publish', 'pbdw'],
    post_hook=[
        "GRANT SELECT ON {{ this }} TO PBDW_READER_ROLE"
    ]
) }}

WITH silver AS (
    SELECT * FROM {{ ref('silver_transactions_conformed') }}
),

gold AS (
    SELECT
        account_id,
        account_name,
        current_nav,
        benchmark
    FROM {{ ref('gold_portfolio_performance') }}
),

-- Explode each transaction into debit + credit journal lines
debit_lines AS (
    SELECT
        s.tx_id,
        1                               AS journal_line_num,
        'DEBIT'                         AS entry_type,
        s.account_id,
        s.tx_date,
        s.tx_type,
        s.gl_category,
        s.ticker,
        s.security_name,
        s.units,
        s.price_local,
        s.debit_amount                  AS journal_amount,
        0                               AS credit_amount,
        s.debit_amount                  AS debit_amount
    FROM silver s
    WHERE s.debit_amount > 0
),

credit_lines AS (
    SELECT
        s.tx_id,
        2                               AS journal_line_num,
        'CREDIT'                        AS entry_type,
        s.account_id,
        s.tx_date,
        s.tx_type,
        s.gl_category,
        s.ticker,
        s.security_name,
        s.units,
        s.price_local,
        s.credit_amount                 AS journal_amount,
        s.credit_amount,
        0                               AS debit_amount
    FROM silver s
    WHERE s.credit_amount > 0
),

combined AS (
    SELECT * FROM debit_lines
    UNION ALL
    SELECT * FROM credit_lines
)

SELECT
    -- ── Journal identifiers ──────────────────────────────────
    c.tx_id
        || '-' || LPAD(CAST(c.journal_line_num AS VARCHAR), 2, '0')
                                        AS journal_entry_id,
    c.tx_id,
    c.journal_line_num,
    c.entry_type,

    -- ── Account ──────────────────────────────────────────────
    c.account_id,
    g.account_name,

    -- ── Transaction detail ───────────────────────────────────
    c.tx_date,
    c.tx_type,
    c.gl_category,
    c.ticker,
    c.security_name,
    c.units,
    c.price_local,

    -- ── Amounts ──────────────────────────────────────────────
    c.journal_amount,
    c.debit_amount,
    c.credit_amount,
    'USD'                               AS currency,

    -- ── Balance check helper ─────────────────────────────────
    SUM(c.debit_amount - c.credit_amount) OVER (
        PARTITION BY c.tx_id
    )                                   AS tx_balance_check,   -- should always = 0

    -- ── PBDW audit ───────────────────────────────────────────
    'SEI_SWP'                           AS data_source,
    CURRENT_TIMESTAMP                 AS pbdw_loaded_at,
    '{{ invocation_id }}'               AS dbt_invocation_id

FROM combined c
LEFT JOIN gold g ON c.account_id = g.account_id
ORDER BY c.tx_date, c.tx_id, c.journal_line_num
