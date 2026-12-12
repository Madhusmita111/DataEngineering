-- Analytics queries & views for Power BI / BI reporting across all 8 business questions
-- Run against DuckDB or PostgreSQL after `dbt run`

-- 1. Total revenue generated over time (monthly trend)
create or replace view analytics.vw_monthly_revenue_trend as
select
    d.year,
    d.month,
    d.month_name,
    o.source_system,
    count(distinct o.order_id) as total_orders,
    round(sum(o.items_subtotal_brl), 2) as item_revenue_brl,
    round(sum(o.freight_total_brl), 2) as freight_revenue_brl,
    round(sum(o.payment_total_brl), 2) as total_payment_brl
from analytics_marts.mart_fact_orders as o
inner join analytics_marts.mart_dim_date as d
    on o.order_date_key = d.date_key
group by d.year, d.month, d.month_name, o.source_system
order by d.year, d.month;

-- 2. Top products and categories by revenue
create or replace view analytics.vw_top_categories as
select
    p.product_category_en,
    count(distinct oi.order_id) as total_orders,
    count(*) as units_sold,
    round(sum(oi.price_brl), 2) as gross_revenue_brl,
    round(sum(oi.item_total_brl), 2) as total_gmv_brl
from analytics_marts.mart_fact_order_items as oi
inner join analytics_marts.mart_dim_product as p
    on oi.product_id = p.product_id
group by p.product_category_en
order by total_gmv_brl desc;

-- 3. Geographical regions generating the most orders
create or replace view analytics.vw_orders_by_state as
select
    c.customer_state,
    count(distinct o.order_id) as total_orders,
    count(distinct o.customer_unique_id) as unique_customers,
    round(sum(o.payment_total_brl), 2) as total_revenue_brl
from analytics_marts.mart_fact_orders as o
inner join analytics_marts.mart_dim_customer as c
    on o.customer_id = c.customer_id
group by c.customer_state
order by total_orders desc;

-- 4 & 5. Delivery SLA: late delivery percentage & average delivery time
create or replace view analytics.vw_delivery_sla_by_state as
select
    customer_state,
    count(*) as delivered_orders,
    sum(case when is_late_delivery then 1 else 0 end) as late_orders,
    round(100.0 * sum(case when is_late_delivery then 1 else 0 end) / count(*), 2) as late_delivery_pct,
    round(avg(delivery_days), 2) as avg_delivery_days
from analytics_marts.mart_fact_orders
where order_status = 'delivered'
  and delivery_days is not null
group by customer_state
order by delivered_orders desc;

-- 6. Customer segments generating the most revenue
create or replace view analytics.vw_customer_segments as
select
    customer_segment,
    count(distinct customer_unique_id) as unique_customers,
    round(sum(lifetime_spend_brl), 2) as segment_revenue_brl,
    round(avg(avg_order_value_brl), 2) as avg_order_value_brl
from (
    select distinct
        customer_unique_id,
        customer_segment,
        lifetime_spend_brl,
        avg_order_value_brl
    from analytics_marts.mart_dim_customer
) as dedup_cust
group by customer_segment
order by segment_revenue_brl desc;

-- 7. Payment method distribution
create or replace view analytics.vw_payment_methods as
select
    primary_payment_type,
    count(*) as order_count,
    round(sum(payment_total_brl), 2) as total_payment_brl,
    round(avg(max_installments), 2) as avg_max_installments
from analytics_marts.mart_fact_orders
group by primary_payment_type
order by order_count desc;
