
  create or replace   view ECOMMERCE_DB.PUBLIC_staging.stg_customers
  
   as (
    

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
FROM ECOMMERCE_DB.PUBLIC.raw_customers
WHERE customer_id IS NOT NULL
  AND email IS NOT NULL
  );

