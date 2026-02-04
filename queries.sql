use dw_proj;

-- Q1. Top 5 products by revenue on weekdays vs weekends with monthly drilldown for a year
select product_id, product_category, month, is_weekend, total_revenue
from (
    select p.product_id, p.product_category, t.month, t.is_weekend, sum(f.revenue) as total_revenue,
    row_number() over (partition by t.is_weekend, t.month order by sum(f.revenue) desc) as rn
    from fact_sales f
    join dim_product p on f.product_id = p.product_id
    join dim_time t on f.time_id = t.time_id
    where t.year = 2017 
    group by p.product_id, p.product_category, t.month, t.is_weekend
) ranked_sales
where rn <= 5
order by is_weekend, month, total_revenue desc;

-- Q2. Customer demographics by total purchase amount with city category breakdown
select c.gender, c.age_group, c.city_category, sum(f.revenue) as total_revenue
from fact_sales f
join dim_customer c on f.customer_id = c.customer_id
group by c.gender, c.age_group, c.city_category
order by total_revenue desc;

-- Q3. Product category sales by occupation
select p.product_category, c.occupation, sum(f.revenue) as total_revenue
from fact_sales f
join dim_product p on f.product_id = p.product_id
join dim_customer c on f.customer_id = c.customer_id
group by p.product_category, c.occupation
order by p.product_category, total_revenue desc;

-- Q4. Total purchases by gender & age group with quarterly trend (current year)
select c.gender, c.age_group, t.quarter, sum(f.revenue) as total_revenue
from fact_sales f
join dim_customer c on f.customer_id = c.customer_id
join dim_time t on f.time_id = t.time_id
where t.year = 2017
group by c.gender, c.age_group, t.quarter
order by c.gender, c.age_group, t.quarter;

-- Q5. Top 5 occupations by product category sales (per category)
select product_category, occupation, total_revenue
from (
  select p.product_category, c.occupation,  sum(f.revenue) as total_revenue, row_number() over (partition by p.product_category order by sum(f.revenue) desc) rn
  from fact_sales f
  join dim_product p on f.product_id = p.product_id
  join dim_customer c on f.customer_id = c.customer_id
  group by p.product_category, c.occupation
) t
where rn <= 5
order by product_category, total_revenue desc;

-- Q6. City Category performance by marital status with monthly breakdown (past 6 months)
select c.city_category, c.marital_status, t.year, t.month, sum(f.revenue) as total_revenue
from fact_sales f
join dim_customer c on f.customer_id = c.customer_id
join dim_time t on f.time_id = t.time_id
where date(t.date) between '2017-01-01' and '2017-06-30' 
group by c.city_category, c.marital_status, t.year, t.month
order by t.year, t.month;

-- Q7. Average purchase amount by stay duration and gender
select c.stay_in_current_city_years, c.gender, avg(f.revenue) as avg_revenue
from fact_sales f
join dim_customer c on f.customer_id = c.customer_id
group by c.stay_in_current_city_years, c.gender
order by c.stay_in_current_city_years, c.gender;

-- Q8. Top 5 revenue-generating city categories by product category
select product_category, city_category, total_revenue
from (
  select p.product_category, c.city_category, sum(f.revenue) as total_revenue, row_number() over (partition by p.product_category order by sum(f.revenue) desc) rn
  from fact_sales f
  join dim_product p on f.product_id = p.product_id
  join dim_customer c on f.customer_id = c.customer_id
  group by p.product_category, c.city_category
) t
where rn <= 5
order by product_category, total_revenue desc;

-- Q9. Monthly sales growth by product category for current year
with monthly as (
  select p.product_category, t.year, t.month, sum(f.revenue) as revenue
  from fact_sales f
  join dim_product p on f.product_id = p.product_id
  join dim_time t on f.time_id = t.time_id
  where t.year = 2017 
  group by p.product_category, t.year, t.month
)
select m.product_category, m.month, m.revenue, ((m.revenue - coalesce(prev.revenue, 0)) / nullif(coalesce(prev.revenue, 0), 0)) * 100.0 as mom_pct_change
from monthly m
left join monthly prev
  on prev.product_category = m.product_category
  and prev.month = m.month - 1 
order by m.product_category, m.month;

-- Q10. Weekend vs Weekday sales by age group for current year
select c.age_group, t.is_weekend, sum(f.revenue) as total_revenue
from fact_sales f
join dim_customer c on f.customer_id = c.customer_id
join dim_time t on f.time_id = t.time_id
where t.year = 2017 
group by c.age_group, t.is_weekend
order by c.age_group, t.is_weekend;

-- Q11. Duplicate of Q1 (Top 5 products weekday/weekend monthly)
select product_id, product_category, month, is_weekend, total_revenue
from (
    select p.product_id, p.product_category, t.month, t.is_weekend, sum(f.revenue) as total_revenue,
        row_number() over (partition by t.is_weekend, t.month order by sum(f.revenue) desc) as rn
    from fact_sales f
    join dim_product p on f.product_id = p.product_id
    join dim_time t on f.time_id = t.time_id
    where t.year = 2017 
    group by p.product_id, p.product_category, t.month, t.is_weekend
) ranked_sales
where rn <= 5
order by is_weekend, month, total_revenue desc;

-- Q12. Quarterly revenue growth rate per store for 2017
with store_q as (
  select f.store_id, s.store_name, t.year, t.quarter, sum(f.revenue) as rev from fact_sales f
  join dim_time t on f.time_id = t.time_id
  join dim_store s on f.store_id = s.store_id
  where t.year = 2017
  group by f.store_id, s.store_name, t.year, t.quarter
)
select store_id, store_name, quarter, rev,((rev - lag(rev) over (partition by store_id order by quarter)) / nullif(lag(rev) over (partition by store_id order by quarter), 0)) * 100.0 as growth_pct
from store_q
order by store_name, quarter;

-- Q13. Supplier sales contribution by store and product
select s.store_name, sup.supplier_name, p.product_id, p.product_category, sum(f.revenue) as total_revenue
from fact_sales f
join dim_product p on f.product_id = p.product_id
left join dim_store s on f.store_id = s.store_id
left join dim_supplier sup on f.supplier_id = sup.supplier_id
group by s.store_name, sup.supplier_name, p.product_id, p.product_category
order by s.store_name, sup.supplier_name, total_revenue desc;

-- Q14. Seasonal analysis by product (season in dim_time)
select p.product_id, t.season, sum(f.revenue) as total_revenue
from fact_sales f
join dim_product p on f.product_id = p.product_id
join dim_time t on f.time_id = t.time_id
group by p.product_id, t.season
order by p.product_id, t.season;

-- Q15. Store-wise and Supplier-wise monthly revenue volatility (month-to-month % change)
with monthly as (
  select f.store_id, f.supplier_id, t.year, t.month, sum(f.revenue) as rev 
  from fact_sales f
  join dim_time t on f.time_id = t.time_id
  group by f.store_id, f.supplier_id, t.year, t.month
)
select store_id, supplier_id, year, month, rev, ((rev - lag(rev) over (partition by store_id, supplier_id order by year, month)) / nullif(lag(rev) over (partition by store_id, supplier_id order by year, month), 0)) * 100.0 as pct_change
from monthly
order by store_id, supplier_id, year, month;

-- Q16. Top 5 products purchased together across multiple orders (product affinity)
-- Self join on order_id to get pairs
select a.product_id as product_a, b.product_id as product_b, count(*) as cnt
from fact_sales a
join fact_sales b on a.order_id = b.order_id and a.product_id < b.product_id
group by a.product_id, b.product_id
order by cnt desc
limit 5;

-- Q17. Yearly revenue trends by store, supplier, and product using ROLLUP
select f.store_id, f.supplier_id, f.product_id, sum(f.revenue) as total_revenue
from fact_sales f
group by f.store_id, f.supplier_id, f.product_id with rollup;

-- Q18. Revenue and volume for H1 and H2 for each product
select p.product_id,
    sum(case when t.month between 1 and 6 then f.revenue else 0 end) as revenue_h1,
    sum(case when t.month between 7 and 12 then f.revenue else 0 end) as revenue_h2,
    sum(f.revenue) as revenue_year,
    sum(case when t.month between 1 and 6 then f.quantity else 0 end) as qty_h1,
    sum(case when t.month between 7 and 12 then f.quantity else 0 end) as qty_h2,
    sum(f.quantity) as qty_year
from fact_sales f
join dim_product p on f.product_id = p.product_id
join dim_time t on f.time_id = t.time_id
group by p.product_id;

-- Q19. Identify high revenue spikes: daily average and days > 2x average per product
with daily as (
  select product_id, time_id as day, sum(revenue) as day_rev
  from fact_sales
  group by product_id, time_id
),
avg_daily as (
  select product_id, avg(day_rev) as avg_rev
  from daily
  group by product_id
)
select d.product_id, d.day, d.day_rev, a.avg_rev,
  case when d.day_rev > 2.0 * a.avg_rev then 1 else 0 end as is_spike
from daily d
join avg_daily a on d.product_id = a.product_id
where d.day_rev > 2.0 * a.avg_rev
order by d.product_id, d.day;

-- Q20: View for STORE_QUARTERLY_SALES
create or replace view store_quarterly_sales as
select coalesce(s.store_name, 'unknown') as store_name, t.year, t.quarter, sum(f.revenue) as total_revenue
from fact_sales f
left join dim_store s on f.store_id = s.store_id
left join dim_time t on f.time_id = t.time_id
group by coalesce(s.store_name, 'unknown'), t.year, t.quarter;

create index idx_fact_sales_store_time on fact_sales (store_id, time_id);
create index idx_dim_time_year_quarter on dim_time (year, quarter);
create index idx_dim_store_name on dim_store (store_name);

select * from store_quarterly_sales
order by store_name, year, quarter;



-- End of queries.sql
set foreign_key_checks = 0;