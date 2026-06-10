-- ============================================================
-- stg_sei_corrections.sql
-- Staging: presents seed_corrections_manifest for SCD2 use.
-- ============================================================

{{ config(
    materialized='view',
    schema='sei_staging',
    tags=['staging']
) }}

SELECT
    correction_id,
    tx_id,
    account_id,
    feed_date,
    correction_date,
    field_name,
    original_value,
    corrected_value,
    CAST(amount_delta_pct AS FLOAT) AS amount_delta_pct,
    is_material,
    amendment_reason,
    authorized_by,
    correction_feed_file,
    status
FROM {{ ref('seed_corrections_manifest') }}
WHERE status = 'APPLIED'
