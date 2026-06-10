-- ============================================================
-- silver_transactions_scd2.sql
-- SCD Type 2 for transaction corrections.
-- Oracle-compatible:
--   TRUE/FALSE        → 1/0
--   NULL::TYPE        → CAST(NULL AS TYPE)
--   '9999-12-31'::DATE → TO_DATE('9999-12-31','YYYY-MM-DD')
--   _ingested_at::DATE → CAST(_ingested_at AS DATE)
--   CURRENT_DATE()    → CURRENT_DATE
--   dbt_utils.generate_surrogate_key → ORA_HASH surrogate
--   Incremental WHERE uses TO_DATE()
-- ============================================================

{{ config(
    materialized='incremental',
    unique_key='tx_surrogate_key',
    incremental_strategy='merge',
    merge_update_columns=['is_current', 'valid_to', '_updated_at'],
    tags=['silver', 'scd2', 'corrections']
) }}

WITH bronze_current AS (
    SELECT * FROM {{ ref('bronze_sei_transactions') }}
),

corrections_today AS (
    SELECT
        tx_id,
        'CLIENT_CORRECTION'             AS correction_type,
        amendment_reason,
        authorized_by,
        CURRENT_DATE                    AS correction_date
    FROM {{ ref('stg_sei_corrections') }}
    WHERE correction_date = CURRENT_DATE
),

-- Records with NO correction: carry forward
unchanged AS (
    SELECT
        b.*,
        0                               AS is_correction,
        CAST(NULL AS VARCHAR2(100))     AS correction_type,
        CAST(NULL AS VARCHAR2(500))     AS amendment_reason,
        CAST(NULL AS VARCHAR2(100))     AS authorized_by,
        CAST(NULL AS DATE)              AS correction_date
    FROM bronze_current b
    LEFT JOIN corrections_today c ON b.tx_id = c.tx_id
    WHERE c.tx_id IS NULL
),

-- Records being corrected: will be expired
expired_originals AS (
    SELECT
        b.*,
        0                               AS is_correction,
        c.correction_type,
        c.amendment_reason,
        c.authorized_by,
        c.correction_date
    FROM bronze_current b
    INNER JOIN corrections_today c ON b.tx_id = c.tx_id
),

-- New corrected version
corrected_versions AS (
    SELECT
        s.tx_id,
        s.account_id,
        s.tx_date_raw,
        s.tx_type_raw,
        s.security_ticker_raw,
        s.units_raw,
        s.price_raw,
        s.amount_raw,
        s.status_raw,
        CAST(NULL AS VARCHAR2(100))     AS error_code_raw,
        s._ingested_at,
        s._dbt_run_at,
        s._dbt_invocation_id,
        'SEI_CORRECTIVE_FEED'           AS _source_system,
        1                               AS is_correction,
        c.correction_type,
        c.amendment_reason,
        c.authorized_by,
        c.correction_date
    FROM {{ ref('stg_sei_corrections') }} s
    INNER JOIN corrections_today c ON s.tx_id = c.tx_id
),

combined AS (
    SELECT * FROM unchanged
    UNION ALL
    SELECT * FROM expired_originals
    UNION ALL
    SELECT * FROM corrected_versions
),

with_scd2 AS (
    SELECT
        -- Oracle surrogate key: ORA_HASH on concatenated key fields
        TO_CHAR(
            ORA_HASH(
                tx_id
                || '|' || TO_CHAR(is_correction)
                || '|' || TO_CHAR(correction_date, 'YYYY-MM-DD')
            )
        )                               AS tx_surrogate_key,

        tx_id,
        account_id,
        tx_date_raw,
        tx_type_raw,
        security_ticker_raw,
        units_raw,
        price_raw,
        amount_raw,
        status_raw,
        error_code_raw,
        is_correction,
        correction_type,
        amendment_reason,
        authorized_by,
        correction_date,

        -- SCD2 validity window (Oracle date literals)
        CASE
            WHEN is_correction = 1      THEN correction_date
            WHEN correction_date IS NOT NULL THEN CAST(_ingested_at AS DATE)
            ELSE CAST(_ingested_at AS DATE)
        END                             AS valid_from,

        CASE
            WHEN correction_date IS NOT NULL
             AND is_correction = 0     THEN correction_date
            ELSE TO_DATE('9999-12-31', 'YYYY-MM-DD')
        END                             AS valid_to,

        CASE
            WHEN correction_date IS NOT NULL
             AND is_correction = 0     THEN 0
            ELSE 1
        END                             AS is_current,

        _ingested_at,
        _source_system,
        CURRENT_TIMESTAMP               AS _updated_at

    FROM combined
)

SELECT * FROM with_scd2

{% if is_incremental() %}
WHERE valid_from >= (
    SELECT COALESCE(
        MAX(valid_from),
        TO_DATE('2000-01-01', 'YYYY-MM-DD')
    )
    FROM {{ this }}
)
   OR tx_surrogate_key IN (
    SELECT tx_surrogate_key FROM {{ this }}
    WHERE is_current = 1
      AND tx_id IN (SELECT tx_id FROM corrections_today)
   )
{% endif %}
