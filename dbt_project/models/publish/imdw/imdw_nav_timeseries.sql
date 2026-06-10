-- ============================================================
-- imdw_nav_timeseries.sql
-- Destination: IMDW
-- Format:      NAV history by account by date — time-series
--              optimized for quantitative and risk systems
-- Consumers:   Risk, quant analytics, performance attribution
-- Grain:       account_id + nav_date
-- ============================================================

{{ config(
    materialized='incremental',
    unique_key=['account_id', 'nav_date'],
    incremental_strategy='merge',
    schema='BBH_IMDW',
    alias='NAV_TIMESERIES',
    tags=['publish', 'imdw'],
    post_hook=[
        "GRANT SELECT ON {{ this }} TO IMDW_READER_ROLE"
    ]
) }}

WITH nav_seed AS (
    SELECT * FROM {{ ref('seed_nav_history') }}
    WHERE nav_usd IS NOT NULL
      AND is_official = 1
),

accounts AS (
    SELECT * FROM {{ ref('seed_accounts') }}
),

-- Compute period returns for quant consumption
with_returns AS (
    SELECT
        n.account_id,
        n.nav_date,
        n.nav_usd,
        n.shares_outstanding,
        n.nav_per_share,
        n.benchmark,
        n.benchmark_return_pct,
        n.portfolio_return_pct,
        n.ytd_return_pct,
        n.inception_return_pct,
        n.cash_balance_usd,
        n.accrued_income_usd,

        -- Day-over-day NAV change
        LAG(n.nav_usd) OVER (
            PARTITION BY n.account_id ORDER BY n.nav_date
        )                                   AS prev_nav_usd,

        n.nav_usd - LAG(n.nav_usd) OVER (
            PARTITION BY n.account_id ORDER BY n.nav_date
        )                                   AS nav_daily_change_usd,

        ROUND(
            (n.nav_usd - LAG(n.nav_usd) OVER (
                PARTITION BY n.account_id ORDER BY n.nav_date
            )) / NULLIF(LAG(n.nav_usd) OVER (
                PARTITION BY n.account_id ORDER BY n.nav_date
            ), 0) * 100
        , 6)                                AS nav_daily_return_pct,

        -- Active return vs benchmark (daily)
        n.portfolio_return_pct - n.benchmark_return_pct
                                            AS active_return_pct,

        -- Row number for time-series ordering
        ROW_NUMBER() OVER (
            PARTITION BY n.account_id ORDER BY n.nav_date
        )                                   AS observation_seq

    FROM nav_seed n
)

SELECT
    -- ── Identifiers ───────────────────────────────────────────
    r.account_id,
    a.account_name,
    a.account_type,
    r.nav_date,
    r.observation_seq,

    -- ── NAV ──────────────────────────────────────────────────
    r.nav_usd,
    r.shares_outstanding,
    r.nav_per_share,
    r.prev_nav_usd,
    r.nav_daily_change_usd,

    -- ── Returns ───────────────────────────────────────────────
    r.nav_daily_return_pct,
    r.portfolio_return_pct          AS period_return_pct,
    r.ytd_return_pct,
    r.inception_return_pct,
    r.benchmark,
    r.benchmark_return_pct,
    r.active_return_pct,

    -- ── Composition ───────────────────────────────────────────
    r.cash_balance_usd,
    r.accrued_income_usd,
    ROUND(r.cash_balance_usd / NULLIF(r.nav_usd, 0) * 100, 4)
                                    AS cash_weight_pct,

    -- ── IMDW audit ────────────────────────────────────────────
    'SEI_SWP'                       AS data_source,
    CURRENT_TIMESTAMP             AS imdw_loaded_at,
    '{{ invocation_id }}'           AS dbt_invocation_id

FROM with_returns r
LEFT JOIN accounts a ON r.account_id = a.account_id

{% if is_incremental() %}
WHERE r.nav_date >= (SELECT MAX(nav_date) FROM {{ this }})
{% endif %}
