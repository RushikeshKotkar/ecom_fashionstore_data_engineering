-- tests/staging/unique_customer_id.sql
select
    customer_id,
    count(*) as count
from ECOMMERCE_DB.PUBLIC_staging.stg_customers
group by customer_id
having count(*) > 1