-- Customers with the highest total spending.
select
    c.customer_id,
    c.customer_name,
    c.region,
    count(*)            as orders,
    sum(f.total_amount) as total_spent
from {{ ref('fact_sales') }}   f
join {{ ref('dim_customer') }} c on f.customer_id = c.customer_id
group by all
order by total_spent desc
limit 10
