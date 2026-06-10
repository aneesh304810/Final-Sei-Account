-- ============================================================
-- bronze_sei_transactions.sql
-- Raw ingestion layer — zero transformation.
-- Oracle-compatible: DATE literals use TO_DATE().
-- ============================================================

{{ config(
    materialized='incremental',
    unique_key='tx_id',
    incremental_strategy='delete+insert',
    tags=['bronze', 'sei', 'transactions']
) }}

WITH raw_src AS (

    SELECT
        tx_id,
        account_id,
        date                        AS tx_date_raw,
        type                        AS tx_type_raw,
        security                    AS security_ticker_raw,
        CAST(units  AS FLOAT)       AS units_raw,
        CAST(price  AS FLOAT)       AS price_raw,
        CAST(amount AS FLOAT)       AS amount_raw,
        status                      AS tx_status_raw,
        error_code                  AS error_code_raw,

        -- Audit columns
        CURRENT_TIMESTAMP           AS _ingested_at,
        CURRENT_TIMESTAMP           AS _dbt_run_at,
        'SEI_API_V1'                AS _source_system

    FROM {{ ref('stg_sei_transactions') }}

    {% if is_incremental() %}
        WHERE date >= (
            SELECT COALESCE(
                MAX(tx_date_raw),
                TO_DATE('2000-01-01', 'YYYY-MM-DD')
            )
            FROM {{ this }}
        )
    {% endif %}

)

SELECT * FROM raw_src
