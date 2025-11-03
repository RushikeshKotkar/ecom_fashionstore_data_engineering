{{ config(
    materialized="view",
    schema="staging"
) }}

select
    customer_id,
    trim(first_name) as first_name,
    trim(last_name) as last_name,
    lower(trim(email)) as email,
    gender,
    age,
    trim(city) as city,
    country,
    registration_date
from {{ source("raw", "raw_customers") }}
where customer_id is not null
  and email is not null
