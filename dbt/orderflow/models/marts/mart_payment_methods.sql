
-- ==============================================
-- ORDERFLOW - PAYMENT METHOD PERFORMANCE
-- ==============================================
-- Grain: one row per payment method
--
-- Source: Gold payment fact table
-- ==============================================

WITH payments AS (

    SELECT
        order_id,
        payment_sequential,
        payment_type,
        payment_installments,
        payment_value

    FROM {{ source('gold', 'fct_payments') }}

),

payment_summary AS (

    SELECT
        payment_type,

        COUNT(*) AS payment_entries,

        COUNT(DISTINCT order_id) AS distinct_orders,

        SUM(payment_value) AS total_payment_value,

        ROUND(
            AVG(payment_value),
            2
        ) AS avg_payment_value,

        ROUND(
            AVG(payment_installments),
            2
        ) AS avg_installments

    FROM payments

    GROUP BY payment_type

)

SELECT
    payment_type,
    payment_entries,
    distinct_orders,
    total_payment_value,
    avg_payment_value,
    avg_installments,

    ROUND(
        100.0 * total_payment_value
        / NULLIF(
            SUM(total_payment_value) OVER (),
            0
        ),
        2
    ) AS payment_value_share_pct

FROM payment_summary
