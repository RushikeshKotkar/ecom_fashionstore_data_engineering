select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      -- tests/staging/unique_customer_id.sql
select
    customer_id,
    count(*) as count
from ECOMMERCE_DB.PUBLIC_staging.stg_customers
group by customer_id
having count(*) > 1
      
    ) dbt_internal_test