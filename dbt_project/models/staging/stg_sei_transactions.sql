-- ============================================================
-- stg_sei_transactions.sql
-- Staging layer: reads seed_stg_transactions (the CSV seed)
-- and presents it with the exact column names the bronze model
-- expects from source('sei_raw', 'stg_sei_transactions').
--
-- In production this model is replaced by an actual source
-- pointing at a landing table populated by the Airflow pipeline.
-- For the demo, it reads directly from the seed.
-- ============================================================

{{ config(
    materialized='view',
    schema='sei_staging',
    tags=['staging']
) }}

SELECT
    tx_id,
    account_id,
    date,
    type,
    security,
    CAST(units   AS FLOAT)  AS units,
    CAST(price   AS FLOAT)  AS price,
    CAST(amount  AS FLOAT)  AS amount,
    status,
    error_code,
    feed_date,
    feed_file,
    record_type,
    _loaded_at
FROM {{ ref('seed_stg_transactions') }}
