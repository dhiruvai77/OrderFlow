
-- Verify that aggregation by payment method
-- preserves payment entries and financial value.

WITH source_totals AS (
    SELECT
        COUNT(*) AS payment_entries,
        SUM(payment_value) AS payment_value
    FROM {{ source('gold', 'fct_payments') }}
),

mart_totals AS (
    SELECT
        SUM(payment_entries) AS payment_entries,
        SUM(total_payment_value) AS payment_value
    FROM {{ ref('mart_payment_methods') }}
)

SELECT
    s.payment_entries AS source_entries,
    m.payment_entries AS mart_entries,
    s.payment_value AS source_value,
    m.payment_value AS mart_value
FROM source_totals s
CROSS JOIN mart_totals m
WHERE s.payment_entries IS DISTINCT FROM m.payment_entries
   OR s.payment_value IS DISTINCT FROM m.payment_value
