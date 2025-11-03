{{ config(materialized='table', schema='marts') }}

WITH stg_customers AS (
    SELECT * FROM {{ ref('stg_customers') }}
)

SELECT
    customer_id,
    first_name,
    last_name,
    first_name || ' ' || last_name as full_name,
    email,
    SPLIT_PART(email, '@', -1) as email_domain,
    gender,
    age,
    city,
    country,
    registration_date as signup_date,
    CASE
        WHEN registration_date >= CURRENT_DATE - 90 THEN 'New'
        WHEN registration_date < CURRENT_DATE - 365 THEN 'Loyal'
        ELSE 'Active'
    END as customer_segment,
    CURRENT_TIMESTAMP() as transformed_at
FROM stg_customers
