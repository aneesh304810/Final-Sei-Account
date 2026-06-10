-- ============================================================
-- stg_sei_accounts.sql
-- Staging: presents seed_accounts as the sei_raw source table.
-- ============================================================

{{ config(
    materialized='view',
    schema='sei_staging',
    tags=['staging']
) }}

SELECT
    account_id,
    account_name,
    account_type,
    currency,
    status,
    benchmark,
    inception_date,
    manager,
    custodian,
    jurisdiction,
    CAST(aum_usd AS FLOAT) AS aum_usd,
    risk_tier
FROM {{ ref('seed_accounts') }}
