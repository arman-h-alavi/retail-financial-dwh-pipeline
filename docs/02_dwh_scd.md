# Dimensional Model (`dwh.*`), SCD Type 2 & Analytical Queries

**Owner:** Person 2 (`feat/p2-dwh`)  
**Source of Truth:** `00_TEAM_CONTRACT.md` (Sections 7.4, 8, 9, 11) & `02_person2_dwh_scd2.md`

---

## 1. Star Schema Architecture

```mermaid
erDiagram
    dim_date {
        int date_key PK "yyyymmdd (UTC)"
        date full_date UK
        int year
        int month
        int day
        int iso_week
        int day_of_week
        smallint batch_id "From ops.batch (NULL outside windows)"
    }

    dim_store {
        int store_sk PK "Identity surrogate key"
        text store_id UK "S01..S08, WEB"
        text channel "POS | ONLINE"
        text region
    }

    dim_product {
        int product_sk PK "Identity surrogate key"
        text product_id UK
        text category
        text product_name
    }

    dim_customer {
        bigint customer_sk PK "Identity surrogate key (SCD Type 2)"
        text customer_id "Natural key (C0000001..)"
        text segment "Versioned attribute"
        text region
        timestamptz valid_from "Inclusive start [valid_from, valid_to)"
        timestamptz valid_to "Exclusive end; open = 9999-12-31T00:00:00Z"
        boolean is_current "At most one TRUE per customer_id"
    }

    fact_sales {
        text line_id PK "Grain: 1 sales line"
        text order_id "Degenerate dimension (COUNT DISTINCT)"
        timestamptz order_ts "UTC"
        int order_date_key FK
        smallint batch_id
        bigint customer_sk FK "Customer version active at order_ts"
        int product_sk FK
        int store_sk FK
        int quantity
        bigint unit_price_minor
        bigint unit_discount_minor
        bigint unit_cost_minor
        bigint sales_after_discount_minor
        bigint sales_cost_minor
    }

    fact_returns {
        text return_id PK "Grain: 1 return item"
        text line_id FK "References fact_sales(line_id)"
        timestamptz return_ts "UTC"
        int return_date_key FK
        smallint return_batch_id
        int sale_date_key FK "From original sale"
        smallint sale_batch_id "From original sale"
        bigint customer_sk FK "Copied verbatim from original fact_sales"
        int product_sk FK "Copied verbatim from original fact_sales"
        int store_sk FK "Copied verbatim from original fact_sales"
        int return_quantity
        bigint refund_minor
        bigint returned_cost_minor
    }

    dim_date ||--o{ fact_sales : "order_date_key"
    dim_date ||--o{ fact_returns : "return_date_key / sale_date_key"
    dim_store ||--o{ fact_sales : "store_sk"
    dim_store ||--o{ fact_returns : "store_sk"
    dim_product ||--o{ fact_sales : "product_sk"
    dim_product ||--o{ fact_returns : "product_sk"
    dim_customer ||--o{ fact_sales : "customer_sk"
    dim_customer ||--o{ fact_returns : "customer_sk"
    fact_sales ||--o{ fact_returns : "line_id"

---
---

# مستند طراحی مدل ابعادی (`dwh.*`)، SCD نوع ۲ و کوئری‌های تحلیلی

**مسئول بخش:** نفر ۲ (`feat/p2-dwh`)  
**مرجع قرارداد:** `00_TEAM_CONTRACT.md` (بخش‌های ۷.۴، ۸، ۹ و ۱۱) و `02_person2_dwh_scd2.md`

---

## ۱. معماری مدل ستاره‌ای (Star Schema)

لایهٔ تحلیلی انبار داده در اسکیمای `dwh` بر پایهٔ معماری **مدل ستاره‌ای (Star Schema)** طراحی شده است و شامل چهار جدول بُعد (`dim_date`، `dim_store`، `dim_product` و `dim_customer`) و دو جدول واقعه (`fact_sales` و `fact_returns`) است. کلیدهای جایگزین (Surrogate Keys) از طریق `IDENTITY` تولید می‌شوند و همهٔ شناسه‌های تجاری از نوع `TEXT`، مبالغ از نوع `BIGINT` (بر حسب واحد خرد) و زمان‌ها از نوع `TIMESTAMPTZ` (به وقت UTC) هستند.

```mermaid
erDiagram
    dim_date {
        int date_key PK "yyyymmdd (UTC)"
        date full_date UK
        int year
        int month
        int day
        int iso_week
        int day_of_week
        smallint batch_id "From ops.batch (NULL outside windows)"
    }

    dim_store {
        int store_sk PK "Identity surrogate key"
        text store_id UK "S01..S08, WEB"
        text channel "POS | ONLINE"
        text region
    }

    dim_product {
        int product_sk PK "Identity surrogate key"
        text product_id UK
        text category
        text product_name
    }

    dim_customer {
        bigint customer_sk PK "Identity surrogate key (SCD Type 2)"
        text customer_id "Natural key (C0000001..)"
        text segment "Versioned attribute"
        text region
        timestamptz valid_from "Inclusive start [valid_from, valid_to)"
        timestamptz valid_to "Exclusive end; open = 9999-12-31T00:00:00Z"
        boolean is_current "At most one TRUE per customer_id"
    }

    fact_sales {
        text line_id PK "Grain: 1 sales line"
        text order_id "Degenerate dimension (COUNT DISTINCT)"
        timestamptz order_ts "UTC"
        int order_date_key FK
        smallint batch_id
        bigint customer_sk FK "Customer version active at order_ts"
        int product_sk FK
        int store_sk FK
        int quantity
        bigint unit_price_minor
        bigint unit_discount_minor
        bigint unit_cost_minor
        bigint sales_after_discount_minor
        bigint sales_cost_minor
    }

    fact_returns {
        text return_id PK "Grain: 1 return item"
        text line_id FK "References fact_sales(line_id)"
        timestamptz return_ts "UTC"
        int return_date_key FK
        smallint return_batch_id
        int sale_date_key FK "From original sale"
        smallint sale_batch_id "From original sale"
        bigint customer_sk FK "Copied verbatim from original fact_sales"
        int product_sk FK "Copied verbatim from original fact_sales"
        int store_sk FK "Copied verbatim from original fact_sales"
        int return_quantity
        bigint refund_minor
        bigint returned_cost_minor
    }

    dim_date ||--o{ fact_sales : "order_date_key"
    dim_date ||--o{ fact_returns : "return_date_key / sale_date_key"
    dim_store ||--o{ fact_sales : "store_sk"
    dim_store ||--o{ fact_returns : "store_sk"
    dim_product ||--o{ fact_sales : "product_sk"
    dim_product ||--o{ fact_returns : "product_sk"
    dim_customer ||--o{ fact_sales : "customer_sk"
    dim_customer ||--o{ fact_returns : "customer_sk"
    fact_sales ||--o{ fact_returns : "line_id"
