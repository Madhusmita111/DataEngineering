-- Production Amazon Redshift Serverless DDL (AWS upgrade target for Gold Star Schema)
-- Demonstrates DISTKEY, SORTKEY, and IAM-authenticated S3 Parquet COPY

create schema if not exists raw_gold;
create schema if not exists monitoring;

create table if not exists raw_gold.dim_customer (
    customer_id varchar(64) not null primary key,
    customer_unique_id varchar(64) not null,
    customer_zip_code_prefix integer,
    customer_city varchar(128),
    customer_state char(2),
    customer_lat double precision,
    customer_lng double precision
)
diststyle all
sortkey (customer_state, customer_unique_id);

create table if not exists raw_gold.dim_product (
    product_id varchar(64) not null primary key,
    product_category_pt varchar(128),
    product_category_en varchar(128),
    product_name_length integer,
    product_description_length integer,
    product_photos_qty integer,
    product_weight_g double precision,
    product_length_cm double precision,
    product_height_cm double precision,
    product_width_cm double precision
)
diststyle all
sortkey (product_category_en);

create table if not exists raw_gold.dim_seller (
    seller_id varchar(64) not null primary key,
    seller_zip_code_prefix integer,
    seller_city varchar(128),
    seller_state char(2),
    seller_lat double precision,
    seller_lng double precision
)
diststyle all;

create table if not exists raw_gold.dim_date (
    date_key integer not null primary key,
    full_date date not null,
    year integer not null,
    quarter integer not null,
    month integer not null,
    month_name varchar(16) not null,
    day_of_month integer not null,
    day_of_week integer not null,
    is_weekend boolean not null
)
diststyle all
sortkey (date_key);

create table if not exists raw_gold.fact_orders (
    order_id varchar(64) not null primary key,
    customer_id varchar(64) not null,
    customer_unique_id varchar(64) not null,
    customer_state char(2),
    order_date_key integer not null,
    order_status varchar(32) not null,
    source_system varchar(32) not null,
    order_purchase_timestamp timestamp not null,
    order_approved_at timestamp,
    order_delivered_carrier_date timestamp,
    order_delivered_customer_date timestamp,
    order_estimated_delivery_date timestamp,
    item_count bigint,
    items_subtotal_brl double precision,
    freight_total_brl double precision,
    payment_total_brl double precision,
    primary_payment_type varchar(32),
    max_installments integer,
    avg_review_score double precision,
    delivery_days double precision,
    is_late_delivery boolean,
    order_year integer,
    order_month integer
)
distkey (customer_id)
sortkey (order_date_key, source_system);

create table if not exists raw_gold.fact_order_items (
    order_id varchar(64) not null,
    order_item_id integer not null,
    product_id varchar(64) not null,
    seller_id varchar(64) not null,
    order_date_key integer not null,
    order_status varchar(32) not null,
    source_system varchar(32) not null,
    shipping_limit_date timestamp,
    price_brl double precision,
    freight_value_brl double precision,
    item_total_brl double precision,
    primary key (order_id, order_item_id)
)
distkey (order_id)
sortkey (order_date_key, product_id);

create table if not exists monitoring.pipeline_run_logs (
    run_id varchar(128) not null,
    pipeline_name varchar(128) not null,
    stage varchar(64) not null,
    status varchar(32) not null,
    records_processed bigint,
    records_quarantined bigint,
    quarantine_pct double precision,
    duration_sec double precision,
    error_message varchar(2000),
    executed_at timestamp default current_timestamp
);

-- Example S3 Parquet COPY (substitute <bucket> and <iam-role-arn> before running):
-- COPY raw_gold.fact_orders
-- FROM 's3://<bucket>/gold/fact_orders/'
-- IAM_ROLE '<iam-role-arn>'
-- FORMAT AS PARQUET;
