{{ config(
    materialized="view",
    schema="staging"
) }}

SELECT
    customer_id,
    TRIM(first_name) AS first_name,
    TRIM(last_name) AS last_name,
    LOWER(TRIM(email)) AS email,
    gender,
    age,
    TRIM(city) AS city,
    country,
    registration_date
FROM {{ source("raw", "raw_customers") }}
WHERE customer_id IS NOT NULL
  AND email IS NOT NULL
