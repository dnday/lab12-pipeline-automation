-- Top 5 products by revenue inside each category.
select
    p.category,
    p.product_name,
    sum(f.quantity)     as units_sold,
    sum(f.total_amount) as revenue,
    row_number() over (partition by p.category order by sum(f.total_amount) desc) as rank_in_category
from {{ ref('fact_sales') }}  f
join {{ ref('dim_product') }} p on f.product_id = p.product_id
group by p.category, p.product_name   -- DuckDB: QUALIFY can't be combined with GROUP BY ALL
qualify rank_in_category <= 5
order by p.category, rank_in_category
