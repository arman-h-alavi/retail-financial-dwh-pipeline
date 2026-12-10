# Dimensional Model (`dwh.*`), SCD Type 2 & Analytical Queries

**Owner:** Person 2 (`feat/p2-dwh`)  
**Source of Truth:** `00_TEAM_CONTRACT.md` (Sections 7.4, 8, 9, 11) & `02_person2_dwh_scd2.md`

---

## 1. Star Schema Architecture

The analytical warehouse layer (`dwh.*`) follows a **Star Schema** consisting of four dimension tables (`dim_date`, `dim_store`, `dim_product`, `dim_customer`) and two fact tables (`fact_sales`, `fact_returns`). Surrogate keys use `IDENTITY` columns, all business IDs are `TEXT`, all monetary amounts are `BIGINT` in minor units (`100 minor = 1 major`), and all timestamps are `TIMESTAMPTZ` in **UTC**.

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
```

---

## 2. Fact Grain & Measure Additivity

### Grain Statements
- **`dwh.fact_sales`:** One row per **validated sales line item** (`line_id`). Because a single order (`order_id`) contains 1–3 line items, order and customer counts must **always** use `COUNT(DISTINCT order_id)` and `COUNT(DISTINCT dim_customer.customer_id)` at the target reporting grain—never summed across subgroups.
- **`dwh.fact_returns`:** One row per **validated return item** (`return_id`), linked by foreign key to its parent `dwh.fact_sales(line_id)`.

### Measures & Financial Rules
| Table | Measure / Metric | Type | Additivity | Formula / Notes |
| :--- | :--- | :--- | :--- | :--- |
| `fact_sales` | `quantity` | `INT` | **Additive** | Units sold on the line item |
| `fact_sales` | `sales_after_discount_minor` | `BIGINT` | **Additive** | `quantity * (unit_price_minor - unit_discount_minor)` |
| `fact_sales` | `sales_cost_minor` | `BIGINT` | **Additive** | `quantity * unit_cost_minor` |
| `fact_sales` | `unit_price_minor`, `unit_discount_minor`, `unit_cost_minor` | `BIGINT` | **Non-additive** | Unit-level rates; must not be summed across lines |
| `fact_returns` | `return_quantity` | `INT` | **Additive** | Units returned on the return item |
| `fact_returns` | `refund_minor` | `BIGINT` | **Additive** | `return_quantity * (unit_price_minor - unit_discount_minor)` from original sale |
| `fact_returns` | `returned_cost_minor` | `BIGINT` | **Additive** | `return_quantity * unit_cost_minor` from original sale |
| Derived KPI | `net_sales_minor` | `BIGINT` | **Additive** | `sales_after_discount_minor - refund_minor` |
| Derived KPI | `net_cost_minor` | `BIGINT` | **Additive** | `sales_cost_minor - returned_cost_minor` |
| Derived KPI | `gross_profit_minor` | `BIGINT` | **Additive** | `net_sales_minor - net_cost_minor` |
| Derived KPI | `order_count`, `customer_count` | `BIGINT` | **Non-additive** | Always `COUNT(DISTINCT order_id)` / `COUNT(DISTINCT customer_id)` |
| Derived KPI | `return_rate` | `NUMERIC` | **Non-additive** | `SUM(returned_units) / SUM(sold_units)` (cohort numerator & denominator reported) |

---

## 3. SCD Type 2 Design (`dwh.dim_customer`)

### Why SCD Type 2?
At the start of Batch 2 (`2025-01-21T00:00:00Z`), 500 customers (`C0000001`–`C0000500`) upgrade to the `VIP` segment. Overwriting their segment in place (SCD Type 1) would retroactively misattribute Batch 1 revenue to `VIP`. SCD Type 2 stores each historical state under its own surrogate key (`customer_sk`) so every sale remains permanently linked to the segment active at `order_ts`.

### Half-Open Intervals `[valid_from, valid_to)` & Database-Level Enforcement
Each version spans `valid_from <= order_ts < valid_to` (initial version starts at `'1900-01-01T00:00:00Z'`; open current version ends at `'9999-12-31T00:00:00Z'`). Half-open intervals prevent both boundary duplication (an order at exactly `2025-01-21T00:00:00Z` maps strictly to `VIP`) and sub-second gaps.

`sql/20_dwh.sql` enforces SCD Type 2 invariants directly inside PostgreSQL:
1. **`CHECK (valid_from < valid_to)`** — blocks empty or reversed intervals.
2. **`UNIQUE (customer_id, valid_from)`** — prevents duplicate version starts.
3. **`EXCLUDE USING gist (customer_id WITH =, tstzrange(valid_from, valid_to, '[)') WITH &&)`** (via `btree_gist`) — physically rejects overlapping intervals at the database engine level.
4. **Partial Unique Index** on `(customer_id) WHERE is_current` — guarantees at most one active row per customer.

### No-Op Filtering & Idempotency
- **No-op changes skipped:** `LAG(segment)` filters consecutive history rows where `segment` did not change so no redundant versions are created.
- **Two-step incremental merge (no deletes):** Step A updates/closes existing `(customer_id, valid_from)` rows first (`valid_to` shrinks, `is_current = false`), clearing the interval before Step B inserts only new `(customer_id, valid_from)` rows. Existing `customer_sk` values are never deleted or regenerated.
- **Single-transaction atomicity:** `python -m retail.dwh load --batch N` runs sequentially (batch-order guard → Type 1 dims → SCD2 `dim_customer` → 1-to-1 temporal verification & `fact_sales` upsert → parent-sale check & `fact_returns` upsert) inside one transaction.

---

## 4. Cross-Batch Return Attribution (With Real Numeric Example)

Returns arrive 1–5 days after the original sale and land in the batch matching `return_ts`. `dwh.fact_returns` copies `customer_sk`, `product_sk`, `store_sk`, `sale_date_key`, and `sale_batch_id` **verbatim from the original `dwh.fact_sales` row**—never from `is_current`.

**Verified Real Example (`dev`, `scripts/trace_record.sql` on `L000002534`):**
- On `2025-01-16T14:08:30Z` (**Batch 1**), customer **`C0000327`** purchased line **`L000002534`** (POS store `S07`, `APPAREL`, `quantity = 1`, `unit_price_minor = 2600`, `unit_discount_minor = 260`, `unit_cost_minor = 1560`). Because `order_ts < 2025-01-21T00:00:00Z`, `fact_sales` mapped it to **`customer_sk = 327`** (`segment = REGULAR`, `valid_from = 1900-01-01`, `valid_to = 2025-01-21`, `is_current = false`), recording `sales_after_discount_minor = 2340` and `sales_cost_minor = 1560`.
- At `2025-01-21T00:00:00Z`, `C0000327` upgraded to **`VIP`**.
- On `2025-01-21T14:08:30Z` (**Batch 2**), the customer returned the item (**`R000000155`**). `fact_returns` preserved **`customer_sk = 327` (`REGULAR`)**, booking `refund_minor = 2340` and `returned_cost_minor = 1560`. Across the full dataset, this line contributes `net_sales_minor = 0` and `gross_profit_minor = 0` strictly within `REGULAR`—preventing `VIP` revenue from being understated.

Full trace evidence: `docs/evidence/queries/trace_L000002534_dev.txt`.

---

## 5. Acceptance Tests Verification (`dev` & `standard`)

| Check | `dev` Result | `standard` Result | Status |
| :--- | :--- | :--- | :---: |
| **AT-1:** `fact_sales` count | `10,000` (exact Manifest) | `1,000,000` (exact Manifest) | **PASS** |
| **AT-1:** `fact_returns` count | `600` (exact Manifest) | `56,905` (exact Manifest) | **PASS** |
| **AT-5:** `dim_customer` versions | `2,500` (`1,500` × 1 ver, `500` × 2 ver) | `100,500` (`99,500` × 1 ver, `500` × 2 ver) | **PASS** |
| **AT-5:** Gaps / current / boundary / return SK violations | `0` across all 5 checks | `0` across all 5 checks | **PASS** |
| **AT-3:** Batch 2 rerun diff & `(line_id, customer_sk)` MD5 | `diff = 0` (`29fbc2059d2ad2e8a33abd407c9d985a`) | `diff = 0` (`15802cd06b69334348fecc0db0c94a62`) | **PASS** |

---

## 6. Analytical Queries Results & Interpretations (`q1`–`q4`)

Full raw `psql` outputs are archived in `docs/evidence/queries/`.

### Q1 — Net Sales & Gross Profit by Channel and Category (`q1_net_sales_profit.sql`)

| Dataset | Channel | Orders (Distinct) | Customers (Distinct) | Net Sales (minor) | Net Cost (minor) | Gross Profit (minor) |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| `dev` | `POS` | 2,962 | 1,537 | 63,492,850 | 41,243,700 | 22,249,150 |
| `dev` | `ONLINE` | 2,036 | 1,273 | 41,018,530 | 26,709,960 | 14,308,570 |
| `standard` | `POS` | 299,960 | 95,060 | 24,947,715,190 | 16,176,494,640 | 8,771,220,550 |
| `standard` | `ONLINE` | 199,919 | 86,423 | 16,652,622,580 | 10,800,100,860 | 5,852,521,720 |

**Interpretation:** Across both scales, the physical `POS` channel (`S01`–`S08`) accounts for ~60% of orders, net sales, and gross profit (`24.95B` vs. `16.65B` minor units on `standard`), while `ONLINE` (`WEB`) accounts for ~40%, with both channels maintaining a consistent ~35.15% gross profit margin. Across the four product categories (`ELECTRONICS`, `SPORT`, `HOME`, `APPAREL`), revenue and gross profit are balanced (~25% each on `standard`, ranging from `3.63B` to `3.69B` minor units in gross profit), and computing sales and returns in separate CTEs guarantees zero join fan-out.

### Q2 — Return Period Attribution (`q2_return_period_attribution.sql`)

| Dataset | Batch 1 → Batch 2 Cross-Batch Returns | Batch 2 → Batch 3 Cross-Batch Returns | Batch 1 Timing Diff (minor) | Batch 2 Timing Diff (minor) | Batch 3 Timing Diff (minor) |
| :--- | :--- | :--- | ---: | ---: | ---: |
| `dev` | 29 returns (54 units, `150,020`) | 35 returns (50 units, `135,430`) | `-150,020` | `+14,590` | `+135,430` |
| `standard` | 2,983 returns (5,166 units, `89,008,140`) | 3,013 returns (5,270 units, `93,050,220`) | `-89,008,140` | `-4,042,080` | `+93,050,220` |

**Interpretation:** Because returns occur 1–5 days after purchase, roughly 10.5% of returns cross batch boundaries (64 of 600 on `dev`; 5,996 of 56,905 on `standard`). Under the contract's Return-Period accounting rule, Batch 1 shows higher net sales than Sale-Period reporting (`+89.01M` minor units on `standard`) because late Batch 1 returns are booked in Batch 2, while Batch 3 absorbs late Batch 2 returns (`-93.05M` minor units); crucially, the sum of timing differences across all three batches nets to **exactly `0`**, confirming full financial conservation.

### Q3 — Cohort Return Rate by Order Group (`q3_return_rate_by_order_group.sql`)

Full 24-row (`3 sale batches × 2 channels × 4 categories`) cohort tables with explicit `returned_units` (numerator) and `sold_units` (denominator) are saved in `docs/evidence/queries/q3_return_rate_by_order_group_dev.txt` and `docs/evidence/queries/q3_return_rate_by_order_group_standard.txt`.

**Interpretation:** Unlike periodic financial reports, cohort return rates attribute every return back to its originating `sale_batch_id` so each cohort's numerator matches its true denominator. Overall unit return rates are tightly centered around **4.14%** on `dev` (`1,044 / 25,192` units) and **3.99%** on `standard` (`99,820 / 2,498,759` units), with virtually identical rates between `POS` (`3.996%`) and `ONLINE` (`3.993%`) on `standard`, and a slight expected dip in Batch 3 cohorts because returns occurring after `2025-03-02` fall outside the 60-day dataset window.

### Q4 — Sales & Returns by SCD Type 2 Customer Version (`q4_sales_by_customer_version.sql`)

| Dataset | Changed Customers Pre-Jan 21 Lines (Old Segments / VIP) | Changed Customers Post-Jan 21 Lines (Old Segments / VIP) | Changed Customers B1→B2 Returns (Mapped to Old Segment, `is_current = f`) |
| :--- | :--- | :--- | :--- |
| `dev` | `852` (`303 LOYAL`, `261 NEW`, `288 REGULAR`) / `0 VIP` | `0 Old` / `1,613 VIP` | `10` returns (`2 LOYAL`, `2 NEW`, `6 REGULAR`; `43,530` minor) |
| `standard` | `1,691` (`586 LOYAL`, `599 NEW`, `506 REGULAR`) / `0 VIP` | `0 Old` / `3,287 VIP` | `16` returns (`4 LOYAL`, `8 NEW`, `4 REGULAR`; `451,760` minor) |

**Interpretation:** Query 4 proves end-to-end SCD Type 2 accuracy across all three batches: `VIP` has zero activity in Batch 1 and appears strictly from Batch 2 onward (`2025-01-21T00:00:00Z`). For the 500 upgraded customers, 100% of pre-upgrade sales remain under their original segments (`LOYAL`, `NEW`, `REGULAR`), 100% of sales on or after the boundary map to `VIP`, and all Batch 2 cross-batch returns of Batch 1 sales (10 on `dev`, 16 on `standard`) stay attached to their historical (`is_current = false`) `customer_sk`.

---

# مستند طراحی مدل ابعادی (`dwh.*`)، SCD نوع ۲ و کوئری‌های تحلیلی

**مسئول بخش:** نفر ۲ (`feat/p2-dwh`)  
**مرجع قرارداد:** `00_TEAM_CONTRACT.md` (بخش‌های ۷.۴، ۸، ۹ و ۱۱) و `02_person2_dwh_scd2.md`

---

## ۱. معماری مدل ستاره‌ای (Star Schema)

لایهٔ تحلیلی انبار داده (`dwh.*`) بر پایهٔ **مدل ستاره‌ای (Star Schema)** شامل چهار جدول بُعد (`dim_date`، `dim_store`، `dim_product` و `dim_customer`) و دو جدول واقعه (`fact_sales` و `fact_returns`) پیاده‌سازی شده است. کلیدهای جایگزین از طریق `IDENTITY` تولید می‌شوند، تمامی شناسه‌های تجاری از نوع `TEXT`، مبالغ پولی از نوع `BIGINT` در واحد خرد (هر ۱۰۰ واحد خرد معادل ۱ واحد اصلی) و تمامی زمان‌ها از نوع `TIMESTAMPTZ` به وقت **UTC** هستند. *(نمودار Mermaid مدل ستاره‌ای در بخش ۱ نسخهٔ انگلیسی همین مستند درج شده است.)*

---

## ۲. دانه (Grain) و جمع‌پذیری سنجه‌ها (Measures)

### تعریف دانهٔ جدول‌های واقعه
- **`dwh.fact_sales`:** هر ردیف نمایانگر **یک قلم فروش معتبر (`line_id`)** است. از آنجا که هر سفارش (`order_id`) بین ۱ تا ۳ قلم دارد، تعداد سفارش‌ها و مشتریان باید **همواره** در سطح گزارش با `COUNT(DISTINCT order_id)` و `COUNT(DISTINCT dim_customer.customer_id)` محاسبه شود و هرگز نباید حاصل جمع زیرگروه‌ها به کار رود.
- **`dwh.fact_returns`:** هر ردیف نمایانگر **یک ردیف مرجوعی معتبر (`return_id`)** است که از طریق کلید خارجی `line_id` به قلم فروش اصلی در `dwh.fact_sales` متصل است.

### فهرست سنجه‌ها و قواعد محاسبه
| جدول | سنجه / شاخص | نوع داده | نوع جمع‌پذیری | فرمول و توضیح |
| :--- | :--- | :--- | :--- | :--- |
| `fact_sales` | `quantity` | `INT` | **جمع‌پذیر (Additive)** | تعداد واحد فروخته‌شده در هر قلم |
| `fact_sales` | `sales_after_discount_minor` | `BIGINT` | **جمع‌پذیر (Additive)** | `quantity * (unit_price_minor - unit_discount_minor)` |
| `fact_sales` | `sales_cost_minor` | `BIGINT` | **جمع‌پذیر (Additive)** | `quantity * unit_cost_minor` |
| `fact_sales` | `unit_price_minor`، `unit_discount_minor`، `unit_cost_minor` | `BIGINT` | **غیرجمع‌پذیر (Non-additive)** | نرخ‌های واحد کالا؛ نباید در سطح چند قلم جمع شوند |
| `fact_returns` | `return_quantity` | `INT` | **جمع‌پذیر (Additive)** | تعداد واحد مرجوع‌شده در هر ردیف مرجوعی |
| `fact_returns` | `refund_minor` | `BIGINT` | **جمع‌پذیر (Additive)** | `return_quantity * (unit_price_minor - unit_discount_minor)` از فروش اصلی |
| `fact_returns` | `returned_cost_minor` | `BIGINT` | **جمع‌پذیر (Additive)** | `return_quantity * unit_cost_minor` از فروش اصلی |
| شاخص مشتق | `net_sales_minor` | `BIGINT` | **جمع‌پذیر (Additive)** | `sales_after_discount_minor - refund_minor` |
| شاخص مشتق | `net_cost_minor` | `BIGINT` | **جمع‌پذیر (Additive)** | `sales_cost_minor - returned_cost_minor` |
| شاخص مشتق | `gross_profit_minor` | `BIGINT` | **جمع‌پذیر (Additive)** | `net_sales_minor - net_cost_minor` |
| شاخص مشتق | `order_count` و `customer_count` | `BIGINT` | **غیرجمع‌پذیر (Non-additive)** | صرفاً با `COUNT(DISTINCT order_id)` و `COUNT(DISTINCT customer_id)` |
| شاخص مشتق | `return_rate` | `NUMERIC` | **غیرجمع‌پذیر (Non-additive)** | نسبت `SUM(returned_units) / SUM(sold_units)` (همراه با صورت و مخرج) |

---

## ۳. طراحی SCD نوع ۲ (`dwh.dim_customer`)

### چرا SCD نوع ۲؟
در آغاز Batch دوم (`2025-01-21T00:00:00Z`)، بخش ۵۰۰ مشتری (`C0000001` تا `C0000500`) به `VIP` ارتقا می‌یابد. بازنویسی درجا (SCD نوع ۱) باعث می‌شد فروش‌های Batch اول این مشتریان نیز به اشتباه زیر بخش `VIP` گزارش شود. در SCD نوع ۲ هر نسخهٔ تاریخی با یک `customer_sk` مستقل نگهداری می‌شود تا هر فروش برای همیشه به بخش فعال مشتری در لحظهٔ `order_ts` متصل بماند.

### بازهٔ نیم‌باز `[valid_from, valid_to)` و تضمین در سطح پایگاه داده
هر نسخه در بازهٔ `valid_from <= order_ts < valid_to` معتبر است (نسخهٔ اولیه از `'1900-01-01T00:00:00Z'` و نسخهٔ باز تا `'9999-12-31T00:00:00Z'`). بازهٔ نیم‌باز همزمان از تکرار در لحظهٔ مرزی (`2025-01-21T00:00:00Z` دقیقاً به `VIP` می‌خورد) و ایجاد شکاف زمانی جلوگیری می‌کند.

در `sql/20_dwh.sql` چهار قید فیزیکی در PostgreSQL تعریف شده است:
1. **`CHECK (valid_from < valid_to)`** برای جلوگیری از بازهٔ نامعتبر یا معکوس.
2. **`UNIQUE (customer_id, valid_from)`** برای جلوگیری از تکرار شروع نسخه.
3. **`EXCLUDE USING gist (customer_id WITH =, tstzrange(valid_from, valid_to, '[)') WITH &&)`** (با افزونهٔ `btree_gist`) که هرگونه درج بازهٔ همپوشان را در سطح موتور پایگاه داده رد می‌کند.
4. **اندیس یکتای جزئی** روی `(customer_id) WHERE is_current` برای تضمین وجود حداکثر یک نسخهٔ فعال به ازای هر مشتری.

### مدیریت تغییرات بی‌اثر و تکرارپذیری (Idempotency)
- **نادیده گرفتن تغییرات بی‌اثر:** با `LAG(segment)` ردیف‌هایی که بخش آن‌ها نسبت به نسخهٔ قبل تغییر نکرده حذف می‌شوند تا نسخهٔ تکراری ساخته نشود.
- **ادغام افزایشی دو مرحله‌ای (بدون حذف ردیف‌ها):** ابتدا نسخه‌های موجود بسته می‌شوند (`UPDATE` برای کوچک کردن `valid_to` و تنظیم `is_current = false`) و سپس فقط نسخه‌های واقعاً جدید `(customer_id, valid_from)` درج می‌شوند؛ بنابراین `customer_sk`های استفاده‌شده در Factها هرگز تغییر نمی‌کنند.
- **تراکنش اتمی:** کل فرمان `python -m retail.dwh load --batch N` در یک تراکنش واحد اجرا می‌شود و در صورت بروز هر خطا به‌طور کامل Rollback می‌گردد.

---

## ۴. انتساب مرجوعی‌های بین‌دوره‌ای به نسخهٔ مشتریِ فروش اصلی (با مثال واقعی)

مرجوعی‌ها ۱ تا ۵ روز پس از فروش ثبت می‌شوند و در فایل Batch مطابق با `return_ts` می‌آیند. هنگام بارگذاری `dwh.fact_returns`، ستون‌های `customer_sk`، `product_sk`، `store_sk`، `sale_date_key` و `sale_batch_id` **عیناً از ردیف فروش اصلی در `dwh.fact_sales`** کپی می‌شوند و هرگز به نسخهٔ فعلی مشتری (`is_current`) متصل نمی‌گردند.

**مثال واقعی اثبات‌شده در دادهٔ `dev` (خروجی `scripts/trace_record.sql` برای `L000002534`):**
- در تاریخ `2025-01-16T14:08:30Z` (**Batch اول**)، مشتری **`C0000327`** قلم **`L000002534`** را از شعبهٔ `S07` (کانال `POS`، دستهٔ `APPAREL`، تعداد `1`، قیمت `2600`، تخفیف `260`، هزینه `1560`) خریداری کرد. به دلیل `order_ts < 2025-01-21T00:00:00Z`، این فروش به **`customer_sk = 327`** (بخش `REGULAR`، بازهٔ `[1900-01-01, 2025-01-21)`، `is_current = false`) با مبلغ فروش پس از تخفیف `2340` و هزینه `1560` متصل شد.
- در تاریخ `2025-01-21T00:00:00Z` بخش این مشتری به **`VIP`** تغییر یافت.
- در تاریخ `2025-01-21T14:08:30Z` (**Batch دوم**)، همین قلم با شناسهٔ **`R000000155`** مرجوع شد. جدول `fact_returns` کلید **`customer_sk = 327` (`REGULAR`)** را حفظ کرد و مبلغ بازگشتی `2340` و هزینهٔ بازگشتی `1560` را ثبت نمود. بدین ترتیب سهم نهایی این قلم در فروش خالص و سود ناخالص دقیقاً `0` و درون بخش `REGULAR` باقی ماند و درآمد بخش `VIP` به‌ناحق کاهش نیافت.

خروجی کامل ردگیری در مسیر `docs/evidence/queries/trace_L000002534_dev.txt` ذخیره شده است.

---

## ۵. خلاصهٔ آزمون‌های پذیرش (`dev` و `standard`)

| آزمون پذیرش | نتیجه در `dev` | نتیجه در `standard` | وضعیت |
| :--- | :--- | :--- | :---: |
| **AT-1:** تعداد `fact_sales` | `10,000` (دقیقاً مطابق Manifest) | `1,000,000` (دقیقاً مطابق Manifest) | **قبول** |
| **AT-1:** تعداد `fact_returns` | `600` (دقیقاً مطابق Manifest) | `56,905` (دقیقاً مطابق Manifest) | **قبول** |
| **AT-5:** نسخه‌های `dim_customer` | `2,500` (`1,500` تک‌نسخه، `500` دونسخه) | `100,500` (`99,500` تک‌نسخه، `500` دونسخه) | **قبول** |
| **AT-5:** نقض شکاف / `is_current` / مرز / `customer_sk` مرجوعی | `0` در هر ۵ بررسی | `0` در هر ۵ بررسی | **قبول** |
| **AT-3:** اجرای مجدد Batch 2 و هش `MD5` | `diff = 0` (`29fbc2059d2ad2e8a33abd407c9d985a`) | `diff = 0` (`15802cd06b69334348fecc0db0c94a62`) | **قبول** |

---

## ۶. نتایج و تفسیر چهار کوئری تحلیلی (`q1` تا `q4`)

خروجی‌های کامل و خام `psql` در پوشهٔ `docs/evidence/queries/` نگهداری می‌شوند.

### ۱) فروش خالص و سود ناخالص به تفکیک کانال و دستهٔ کالا (`q1_net_sales_profit.sql`)
در هر دو مجموعهٔ `dev` و `standard`، کانال حضوری (`POS`) حدود ۶۰ درصد از سفارش‌ها، فروش خالص و سود ناخالص را تشکیل می‌دهد (در `standard`: فروش خالص `24,947,715,190` و سود ناخالص `8,771,220,550` واحد خرد) و کانال آنلاین (`ONLINE`) حدود ۴۰ درصد (فروش خالص `16,652,622,580` و سود ناخالص `5,852,521,720` واحد خرد)، در حالی که حاشیهٔ سود ناخالص هر دو کانال به‌طور یکنواخت حدود ۳۵٫۱۵ درصد است. در سطح چهار دستهٔ کالا (`ELECTRONICS`، `SPORT`، `HOME` و `APPAREL`) نیز توزیع سود ناخالص متوازن (~۲۵ درصد برای هر دسته، بین `3.63B` تا `3.69B` واحد خرد در `standard`) بوده و تجمیع جداگانهٔ فروش و مرجوعی در CTEهای مستقل از هرگونه خطای تکرار (Fan-out) جلوگیری کرده است.

### ۲) انتساب دوره‌ای مرجوعی‌ها (`q2_return_period_attribution.sql`)
به دلیل فاصلهٔ ۱ تا ۵ روزه بین فروش و مرجوعی، حدود ۱۰٫۵ درصد مرجوعی‌ها بین‌دوره‌ای هستند (در `dev`: ۲۹ مرجوعی از Batch 1 در Batch 2 و ۳۵ مرجوعی از Batch 2 در Batch 3؛ در `standard`: ۲٬۹۸۳ مرجوعی با مبلغ `89,008,140` از Batch 1 در Batch 2 و ۳٬۰۱۳ مرجوعی با مبلغ `93,050,220` از Batch 2 در Batch 3). در گزارش «دورهٔ مرجوعی» (مبنای قرارداد)، Batch 1 نسبت به گزارش «دورهٔ فروش» به میزان `89,008,140` واحد خرد فروش خالص بیشتری نشان می‌دهد و Batch 3 مرجوعی‌های دیرهنگام Batch 2 را جذب می‌کند؛ اما مجموع اختلاف زمانی سه Batch دقیقاً برابر **`0`** است که حفظ کامل تراز مالی را اثبات می‌کند.

### ۳) نرخ مرجوعی گروه‌های سفارش — Cohort (`q3_return_rate_by_order_group.sql`)
برخلاف گزارش دوره‌ای، در تحلیل نرخ مرجوعی گروه سفارش، تمام واحدهای مرجوع‌شده تا پایان داده به `sale_batch_id` فروش اصلی نسبت داده می‌شوند و صورت (`returned_units`) و مخرج (`sold_units`) هر ۲۴ گروه (`۳ Batch × ۲ کانال × ۴ دسته`) در فایل‌های شواهد ذخیره شده است. نرخ مرجوعی کل حدود **۴٫۱۴٪** در `dev` (`1,044 / 25,192`) و **۳٫۹۹٪** در `standard` (`99,820 / 2,498,759`) است؛ تفاوت میان `POS` (`3.996%`) و `ONLINE` (`3.993%`) در `standard` ناچیز بوده و افت جزئی نرخ در گروه‌های Batch 3 ناشی از سانسور زمانی مرجوعی‌های پس از پایان بازهٔ ۶۰روزه (`2025-03-02`) است.

### ۴) فروش و مرجوعی به تفکیک نسخهٔ مشتری (`q4_sales_by_customer_version.sql`)
این کوئری صحت کامل SCD نوع ۲ را در هر دو مقیاس اثبات می‌کند: بخش `VIP` در Batch اول هیچ تراکنشی ندارد و دقیقاً از آغاز Batch دوم (`2025-01-21T00:00:00Z`) ظاهر می‌شود. برای ۵۰۰ مشتری تغییرکرده، ۱۰۰٪ فروش‌های پیش از ۲۱ ژانویه زیر بخش‌های قبلی (`852` قلم در `dev` و `1,691` قلم در `standard` با `0` قلم `VIP`)، ۱۰۰٪ فروش‌های از ۲۱ ژانویه به بعد زیر `VIP` (`1,613` قلم در `dev` و `3,287` قلم در `standard`) و تمامی مرجوعی‌های Batch 2 متعلق به فروش‌های Batch 1 (`10` مورد در `dev` و `16` مورد در `standard`) زیر نسخهٔ تاریخی قبلی (`is_current = false`) ثبت شده‌اند.
