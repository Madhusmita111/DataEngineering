# Entity-Relationship Diagram & Key Findings (Olist Dataset)

## 1. Source Schema ER Diagram (9 Raw Olist Tables)

```mermaid
erDiagram
    OLIST_CUSTOMERS ||--o{ OLIST_ORDERS : "places (customer_id)"
    OLIST_ORDERS ||--|{ OLIST_ORDER_ITEMS : "contains (order_id)"
    OLIST_ORDERS ||--o{ OLIST_ORDER_PAYMENTS : "paid via (order_id)"
    OLIST_ORDERS ||--o{ OLIST_ORDER_REVIEWS : "reviewed in (order_id)"
    OLIST_PRODUCTS ||--o{ OLIST_ORDER_ITEMS : "sold as (product_id)"
    OLIST_SELLERS ||--o{ OLIST_ORDER_ITEMS : "fulfills (seller_id)"
    PRODUCT_CATEGORY_TRANSLATION ||--o{ OLIST_PRODUCTS : "translates (product_category_name)"
    OLIST_GEOLOCATION }o--o{ OLIST_CUSTOMERS : "zip prefix"
    OLIST_GEOLOCATION }o--o{ OLIST_SELLERS : "zip prefix"

    OLIST_CUSTOMERS {
        string customer_id PK
        string customer_unique_id
        int customer_zip_code_prefix
        string customer_city
        string customer_state
    }
    OLIST_ORDERS {
        string order_id PK
        string customer_id FK
        string order_status
        timestamp order_purchase_timestamp
        timestamp order_approved_at
        timestamp order_delivered_carrier_date
        timestamp order_delivered_customer_date
        timestamp order_estimated_delivery_date
    }
    OLIST_ORDER_ITEMS {
        string order_id PK,FK
        int order_item_id PK
        string product_id FK
        string seller_id FK
        timestamp shipping_limit_date
        float price
        float freight_value
    }
    OLIST_ORDER_PAYMENTS {
        string order_id PK,FK
        int payment_sequential PK
        string payment_type
        int payment_installments
        float payment_value
    }
    OLIST_ORDER_REVIEWS {
        string review_id PK
        string order_id PK,FK
        int review_score
        string review_comment_title
        string review_comment_message
        timestamp review_creation_date
        timestamp review_answer_timestamp
    }
    OLIST_PRODUCTS {
        string product_id PK
        string product_category_name FK
        float product_name_lenght
        float product_description_lenght
        float product_photos_qty
        float product_weight_g
        float product_length_cm
        float product_height_cm
        float product_width_cm
    }
    OLIST_SELLERS {
        string seller_id PK
        int seller_zip_code_prefix
        string seller_city
        string seller_state
    }
    PRODUCT_CATEGORY_TRANSLATION {
        string product_category_name PK
        string product_category_name_english
    }
    OLIST_GEOLOCATION {
        int geolocation_zip_code_prefix
        float geolocation_lat
        float geolocation_lng
        string geolocation_city
        string geolocation_state
    }
```

## 2. Observed Table Profiles & Keys (Verified via Pandas)

| Table | Rows | Columns | Primary Key | Key Unique? | Notable Data Quality Findings |
| :--- | ---: | ---: | :--- | :--- | :--- |
| `olist_orders_dataset.csv` | 99,441 | 8 | `order_id` | Yes | 160 null `order_approved_at`; 1,783 null carrier dates; 2,965 null customer delivery dates (including 8 with `order_status='delivered'`). |
| `olist_customers_dataset.csv` | 99,441 | 5 | `customer_id` | Yes | `customer_id` is 1:1 with orders; `customer_unique_id` has 96,096 unique individuals (tracks repeat buyers). |
| `olist_order_items_dataset.csv` | 112,650 | 7 | `(order_id, order_item_id)` | Yes | Covers 98,666 orders (775 orders have no line items, e.g. canceled/unavailable). |
| `olist_order_payments_dataset.csv` | 103,886 | 5 | `(order_id, payment_sequential)` | Yes | Covers 99,440 orders (1 order missing payment record); 5 payment types. |
| `olist_order_reviews_dataset.csv` | 99,224 | 7 | `(review_id, order_id)` | Composite | `review_id` alone has 98,410 unique values across 99,224 rows; 88.34% null comment titles, 58.70% null comment messages. |
| `olist_products_dataset.csv` | 32,951 | 9 | `product_id` | Yes | 610 products (1.85%) missing category/name/description/photos; 2 missing dimensions/weight; 13 products across 2 categories missing from translation table. Source typos: `product_name_lenght`, `product_description_lenght`. |
| `olist_sellers_dataset.csv` | 3,095 | 4 | `seller_id` | Yes | Clean, 0 nulls. |
| `product_category_name_translation.csv` | 71 | 2 | `product_category_name` | Yes | Maps Portuguese categories to English; 2 product categories not present in lookup. |
| `olist_geolocation_dataset.csv` | 1,000,163 | 5 | None (raw) | No | 261,831 exact duplicate rows; 19,015 unique zip prefixes. Must be aggregated per `zip_code_prefix` before joining. |

**Total raw records across all 9 files:** 1,550,922 rows.

## 3. Target Gold Star Schema (Stages 3 & 4)

```mermaid
erDiagram
    DIM_CUSTOMER ||--o{ FACT_ORDERS : "customer_key"
    DIM_DATE ||--o{ FACT_ORDERS : "order_date_key"
    FACT_ORDERS ||--|{ FACT_ORDER_ITEMS : "order_id"
    DIM_PRODUCT ||--o{ FACT_ORDER_ITEMS : "product_key"
    DIM_SELLER ||--o{ FACT_ORDER_ITEMS : "seller_key"

    FACT_ORDERS {
        string order_id PK
        string customer_id FK
        string customer_unique_id
        int order_date_key FK
        string order_status
        string source_system
        timestamp order_purchase_timestamp
        timestamp order_delivered_customer_date
        timestamp order_estimated_delivery_date
        float items_subtotal_brl
        float freight_total_brl
        float payment_total_brl
        float delivery_days
        boolean is_late_delivery
    }
    FACT_ORDER_ITEMS {
        string order_id PK,FK
        int order_item_id PK
        string product_id FK
        string seller_id FK
        float price_brl
        float freight_value_brl
        float item_total_brl
    }
    DIM_CUSTOMER {
        string customer_id PK
        string customer_unique_id
        int customer_zip_code_prefix
        string customer_city
        string customer_state
    }
    DIM_PRODUCT {
        string product_id PK
        string product_category_pt
        string product_category_en
        int product_name_length
        int product_description_length
        int product_photos_qty
        float product_weight_g
    }
    DIM_SELLER {
        string seller_id PK
        int seller_zip_code_prefix
        string seller_city
        string seller_state
    }
    DIM_DATE {
        int date_key PK
        date full_date
        int year
        int quarter
        int month
        string month_name
        int day_of_week
        boolean is_weekend
    }
```
