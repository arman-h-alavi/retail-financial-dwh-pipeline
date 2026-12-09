# Operational Ingestion, Validation & 3NF OLTP Model (`retail.ingest`)

## 1. Architecture & Execution Flow

The ingestion pipeline (`src/retail/ingest/`) implements a deterministic, three-layer operational landing and normalization architecture in PostgreSQL across isolated dataset environments (`retail_dev`, `retail_standard`, and `retail_fixture`):

1. **DDL Initialization (`sql/10_raw.sql`, `sql/11_stg.sql`, `sql/12_oltp.sql`):** Creates the `raw`, `stg`, and `oltp` schemas, safe type-casting functions (`stg.try_int`, `stg.try_bigint`, `stg.try_timestamptz`), `raw` immutability triggers, referential constraints, and 8 performance indexes.
2. **Manifest-Verified Streaming Load (`src/retail/ingest/loader.py`):** Verifies SHA-256 checksums and row counts against `MANIFEST.json`, enforces sequential batch ordering (`1 -> 2 -> 3`), streams `.csv`, `.csv.gz`, and `.jsonl.gz` files via `psycopg` `COPY ... FROM STDIN`, and records file provenance in `ops.file_load`.
3. **Set-Based Staging Validation & 3NF Upsert (`src/retail/ingest/validator.py`):** Synchronizes reference entities and point-in-time customer segment history (`effective_ts < period_end(batch_id)`), classifies every raw sales and return row into `VALID`, `DUPLICATE`, or `REJECTED` inside `stg.*`, and upserts clean records into `oltp.*`.
4. **Isolated Quality Fixture Runner (`src/retail/ingest/fixture.py`):** Executes `quality_fixture.jsonl` exclusively inside `retail_fixture` (`batch_id = 0`) with `CHANNEL_MISMATCH` disabled and asserts exact counts (`1` `VALID`, `1` `DUPLICATE`, `3` `REJECTED`).

### CLI Entry Points

| Command | Module Handler | Description |
| :--- | :--- | :--- |
| `python -m retail.ingest init` | `__main__.py:run_init` | Executes `10_raw.sql`, `11_stg.sql`, and `12_oltp.sql` in the active `DATASET` database. |
| `python -m retail.ingest load --batch <1\|2\|3>` | `loader.py:run_load` | Validates `MANIFEST.json` SHA-256 digests and loads reference and batch files into `raw.*`. |
| `python -m retail.ingest validate --batch <1\|2\|3>` | `validator.py:run_validate` | Runs set-based validation into `stg.*` and promotes `VALID` rows into `oltp.*`. |
| `python -m retail.ingest fixture` | `fixture.py:run_fixture` | Resets `retail_fixture` schemas and validates `quality_fixture.jsonl` (`batch_id = 0`). |

---

## 2. Operational Entity-Relationship Diagram (3NF OLTP)

```mermaid
erDiagram
    CUSTOMER ||--o{ CUSTOMER_SEGMENT_HISTORY : "tracks segment versions"
    CUSTOMER ||--o{ SALES_ORDER : "places"
    STORE ||--o{ SALES_ORDER : "fulfills"
    SALES_ORDER ||--|{ ORDER_LINE : "contains"
    PRODUCT ||--o{ ORDER_LINE : "sold in"
    ORDER_LINE ||--o{ RETURN_ITEM : "returned via"

    CUSTOMER {
        text customer_id PK
        text segment
        text region
    }

    CUSTOMER_SEGMENT_HISTORY {
        text customer_id PK, FK
        timestamptz effective_ts PK
        text segment
        text source
    }

    PRODUCT {
        text product_id PK
        text category
        text product_name
    }

    STORE {
        text store_id PK
        text channel
        text region
    }

    SALES_ORDER {
        text order_id PK
        timestamptz order_ts
        text customer_id FK
        text store_id FK
        smallint batch_id
    }

    ORDER_LINE {
        text line_id PK
        text order_id FK
        text product_id FK
        int quantity
        bigint unit_price_minor
        bigint unit_discount_minor
        bigint unit_cost_minor
        smallint batch_id
    }

    RETURN_ITEM {
        text return_id PK
        text line_id FK
        timestamptz return_ts
        int quantity
        smallint batch_id
    }
```

---

## 3. Third Normal Form (3NF) Normalization & Data Types

* **Header-Line Decomposition (`oltp.sales_order` vs. `oltp.order_line`):** Raw POS and online feeds arrive denormalized at line-item grain (`line_id`), repeating `order_ts`, `customer_id`, and `store_id` on every line of a multi-item order. Separating `oltp.sales_order` (keyed by `order_id`) from `oltp.order_line` (keyed by `line_id`) eliminates partial and transitive non-key dependencies on `line_id`, satisfying Third Normal Form (3NF) and preventing header anomalies (`INCONSISTENT_ORDER`).
* **Point-in-Time Segment Versioning (`oltp.customer_segment_history`):** Baseline customer segments from `customers.csv` are recorded with `effective_ts = '1900-01-01T00:00:00Z'` and `source = 'INITIAL'`. Subsequent transitions from `customer_changes.csv` are applied only when `effective_ts < ops.batch.period_end` (`source = 'CHANGE'`), preserving full temporal auditability for downstream SCD Type 2 warehouse dimensions while keeping `oltp.customer.segment` synchronized to the latest effective version.
* **Exact Monetary & Temporal Types:** All monetary columns (`unit_price_minor`, `unit_discount_minor`, `unit_cost_minor`) are stored as `bigint` minor currency units (cents) rather than floating-point types to eliminate binary rounding drift. All timestamps (`order_ts`, `return_ts`, `effective_ts`, `loaded_at`, `validated_at`) use `timestamptz`.

---

## 4. Constraints & Raw Layer Immutability

### Raw Layer Immutability (`sql/10_raw.sql`)
All seven `raw.*` tables (`raw.pos_sales`, `raw.online_sales`, `raw.returns`, `raw.customers`, `raw.products`, `raw.stores`, `raw.customer_changes`) enforce append/reload-only immutability:
* Each table defines `PRIMARY KEY (source_file, row_num)` to preserve exact source file lineage.
* A `BEFORE UPDATE` statement-level trigger (`trg_forbid_update`) invokes `raw.forbid_update()`, raising an exception on any `UPDATE` attempt. Idempotent batch reloads delete strictly by `source_file` and re-insert within the same transaction.

### Staging & OLTP Integrity Constraints (`sql/11_stg.sql`, `sql/12_oltp.sql`)

| Table | Constraint Type | Definition | Purpose |
| :--- | :--- | :--- | :--- |
| `stg.sales_line` | `CHECK` | `status IN ('VALID', 'DUPLICATE', 'REJECTED')` | Restricts staging classification outcomes. |
| `stg.return_item` | `CHECK` | `status IN ('VALID', 'DUPLICATE', 'REJECTED')` | Restricts staging return classification outcomes. |
| `oltp.customer_segment_history` | `PRIMARY KEY` / `FK` / `CHECK` | `PK (customer_id, effective_ts)`, `FK -> oltp.customer`, `source IN ('INITIAL', 'CHANGE')` | Enforces unique version timestamps per customer. |
| `oltp.store` | `CHECK` | `channel IN ('POS', 'ONLINE')` | Enforces valid retail fulfillment channels. |
| `oltp.sales_order` | `FOREIGN KEY` | `customer_id -> oltp.customer`, `store_id -> oltp.store` | Guarantees valid customer and store references. |
| `oltp.order_line` | `FOREIGN KEY` / `CHECK` | `order_id -> oltp.sales_order`, `product_id -> oltp.product`, `quantity > 0`, `unit_price_minor >= 0`, `0 <= unit_discount_minor <= unit_price_minor`, `unit_cost_minor >= 0` | Prevents zero/negative quantities, negative prices/costs, and discounts exceeding unit price. |
| `oltp.return_item` | `FOREIGN KEY` / `CHECK` | `line_id -> oltp.order_line`, `quantity > 0` | Prevents orphan returns and non-positive return quantities. |

---

## 5. Indexing Strategy

Eight indexes across `stg` and `oltp` accelerate batch filtering, staging promotion, cross-batch deduplication, and downstream warehouse extraction:

| Index Name | Table & Columns | Query Pattern Accelerated |
| :--- | :--- | :--- |
| `idx_stg_sales_line_batch_status` | `stg.sales_line (batch_id, status)` | Filtering `status = 'VALID'` rows during `oltp.sales_order` and `oltp.order_line` promotion and batch metrics aggregation. |
| `idx_stg_return_item_batch_status` | `stg.return_item (batch_id, status)` | Filtering `status = 'VALID'` return rows during `oltp.return_item` promotion and batch metrics aggregation. |
| `idx_oltp_order_line_order_id` | `oltp.order_line (order_id)` | Joining `oltp.order_line` to `oltp.sales_order` to validate `RETURN_BEFORE_SALE` (`return_ts < order_ts`). |
| `idx_oltp_order_line_product_id` | `oltp.order_line (product_id)` | Foreign-key lookups and product-level aggregations for downstream DWH fact loading. |
| `idx_oltp_sales_order_customer_id` | `oltp.sales_order (customer_id)` | Customer order history lookups and customer-level reconciliation. |
| `idx_oltp_sales_order_order_ts` | `oltp.sales_order (order_ts)` | Time-windowed batch extraction for downstream DWH `fact_sales` incremental loads. |
| `idx_oltp_sales_order_store_id` | `oltp.sales_order (store_id)` | Store-level sales joins and channel reconciliation. |
| `idx_oltp_return_item_line_id` | `oltp.return_item (line_id)` | Aggregating prior-batch returned quantities per `line_id` to enforce `RETURN_QTY_EXCEEDS_SOLD`. |

---

## 6. ACID Properties in `retail.ingest`

* **Atomicity:** Both `run_load` and `run_validate` execute inside a single explicit `psycopg` transaction (`with connect(active_ds) as conn: ... conn.commit()`). If a SHA-256 mismatch, row-count mismatch, or mid-pipeline exception occurs (verified by `test_idempotency_order_and_acid` injecting a failure in `validate_and_upsert_returns`), PostgreSQL rolls back the entire transaction so no partial rows remain in `raw.*`, `stg.*`, `oltp.*`, or `ops.file_load`.
* **Consistency:** Set-based SQL CTEs evaluate all structural, domain, referential, cross-line, and cross-batch rules prior to `oltp.*` promotion, backed by database-level `PRIMARY KEY`, `FOREIGN KEY`, `NOT NULL`, and `CHECK` constraints (`quantity > 0`, `unit_discount_minor <= unit_price_minor`).
* **Isolation:** Explicit transaction boundaries (`autocommit=False`) isolate uncommitted staging writes from concurrent readers (`retail_ro` and downstream warehouse jobs). In addition, both `run_load` and `run_validate` enforce strict chronological batch ordering (`Batch 1 -> Batch 2 -> Batch 3`), rejecting out-of-order execution before mutating state.
* **Durability:** Once `conn.commit()` completes, PostgreSQL WAL persistence guarantees durability across container restarts, while `ops.file_load` stores the committed `sha256`, `row_count`, and `loaded_at` timestamp for auditability and idempotent re-runs.

---

## 7. Validation Rules & Rejection Precedence

### Sales Line Validation Order (`stg.sales_line`)

Rules are evaluated strictly in the order below so deterministic root causes are assigned when multiple anomalies coexist:

| Priority | `reject_reason` | `status` | Condition |
| :--- | :--- | :--- | :--- |
| 1 | `NULL_REQUIRED_FIELD` | `REJECTED` | Any required field (`line_id`, `order_id`, `order_ts`, `customer_id`, `product_id`, `store_id`, `quantity`, `unit_price_minor`, `unit_discount_minor`, `unit_cost_minor`) is missing or blank. |
| 2 | `INVALID_TYPE` | `REJECTED` | Malformed JSON line or unparseable `order_ts` (`timestamptz`), `quantity` (`int`), or minor-unit integer fields (`bigint`). |
| 3 | `NON_POSITIVE_QUANTITY` | `REJECTED` | `quantity <= 0`. |
| 4 | `INVALID_AMOUNT` | `REJECTED` | `unit_price_minor < 0`, `unit_discount_minor < 0`, `unit_cost_minor < 0`, or `unit_discount_minor > unit_price_minor`. |
| 5 | `UNKNOWN_CUSTOMER` | `REJECTED` | `customer_id` not present in `oltp.customer`. |
| 6 | `UNKNOWN_PRODUCT` | `REJECTED` | `product_id` not present in `oltp.product`. |
| 7 | `UNKNOWN_STORE` | `REJECTED` | `store_id` not present in `oltp.store`. |
| 8 | `CHANNEL_MISMATCH` | `REJECTED` | `oltp.store.channel` does not match source feed (`POS` vs. `ONLINE`); disabled only when `fixture_mode=True`. |
| 9 | `INCONSISTENT_ORDER` | `REJECTED` | Rows passing rules 1–8 share an `order_id` with conflicting `(order_ts, customer_id, store_id)` within the batch or against `oltp.sales_order`. |
| 10 | `DUPLICATE_LINE_ID` | `DUPLICATE` | `line_id` already exists in a prior batch (`oltp.order_line`) or appears more than once among candidate rows in the current batch (`row_num > 1`). |

### Return Item Validation Order (`stg.return_item`)

| Priority | `reject_reason` | `status` | Condition |
| :--- | :--- | :--- | :--- |
| 1 | `NULL_REQUIRED_FIELD` | `REJECTED` | `return_id`, `line_id`, `return_ts`, or `quantity` is missing or blank. |
| 2 | `INVALID_TYPE` | `REJECTED` | `return_ts` cannot be parsed as `timestamptz` or `quantity` cannot be parsed as `int`. |
| 3 | `NON_POSITIVE_QUANTITY` | `REJECTED` | `quantity <= 0`. |
| 4 | `ORPHAN_RETURN` | `REJECTED` | `line_id` does not exist in `oltp.order_line` (checked across current and prior batches). |
| 5 | `RETURN_BEFORE_SALE` | `REJECTED` | `return_ts < oltp.sales_order.order_ts`. |
| 6 | `RETURN_QTY_EXCEEDS_SOLD` | `REJECTED` | Cumulative returned quantity (prior batches + running batch sum for `line_id`) exceeds `oltp.order_line.quantity`. |
| 7 | `DUPLICATE_RETURN_ID` | `DUPLICATE` | `return_id` already exists in `oltp.return_item` from a prior batch or is duplicated within the current batch. |

---

## 8. Verification Results & Manifest Parity

### Quality Fixture Isolation (`retail_fixture`)
Running `python -m retail.ingest fixture` against `quality_fixture.jsonl` (`batch_id = 0`) produced the required 5-row classification without modifying `retail_dev`:

| Row | `line_id` | `status` | `reject_reason` | Verification Note |
| :--- | :--- | :--- | :--- | :--- |
| 1 | `OK1` | `VALID` | `NULL` | Promoted to `oltp.sales_order` and `oltp.order_line` (`CHANNEL_MISMATCH` disabled in fixture mode). |
| 2 | `OK1` | `DUPLICATE` | `DUPLICATE_LINE_ID` | Duplicate of row 1 `line_id` flagged in `stg.sales_line`. |
| 3 | `BAD1` | `REJECTED` | `NON_POSITIVE_QUANTITY` | Rejected due to `quantity <= 0`. |
| 4 | `BAD2` | `REJECTED` | `UNKNOWN_PRODUCT` | Rejected due to missing `product_id` in `oltp.product`. |
| 5 | `BAD3` | `REJECTED` | `NULL_REQUIRED_FIELD` | Rejected due to null/empty required field. |

```json
{"stage":"fixture","dataset":"dev","batch_id":0,"status":"SUCCESS","rows_in":5,"rows_valid":1,"rows_rejected":3,"rows_duplicate":1,"duration_s":0.187}
```

### Dataset Manifest Parity (`retail_dev` & `retail_standard`)

Per-batch file loads recorded in `ops.file_load` for `retail_dev`:

| Batch | POS File (`raw.pos_sales`) | Online File (`raw.online_sales`) | Returns File (`raw.returns`) | Total Batch Rows Loaded |
| :--- | :--- | :--- | :--- | :--- |
| Batch 1 | `pos_batch_01.csv.gz` (`1,982`) | `online_batch_01.jsonl.gz` (`1,351`) | `returns_batch_01.csv.gz` (`172`) | `3,505` |
| Batch 2 | `pos_batch_02.csv.gz` (`2,025`) | `online_batch_02.jsonl.gz` (`1,308`) | `returns_batch_02.csv.gz` (`226`) | `3,559` |
| Batch 3 | `pos_batch_03.csv.gz` (`1,950`) | `online_batch_03.jsonl.gz` (`1,384`) | `returns_batch_03.csv.gz` (`202`) | `3,536` |
| **Total** | **`5,957`** | **`4,043`** | **`600`** | **`10,600`** |

Final post-validation table row counts verified against `MANIFEST.json` (`docs/evidence/ingest/manifest_parity.txt`):

| Table / Metric | `retail_dev` Count | `retail_standard` Count | Parity Status |
| :--- | ---: | ---: | :--- |
| `raw.pos_sales` | `5,957` | `599,999` | Matches `MANIFEST.json` |
| `raw.online_sales` | `4,043` | `400,001` | Matches `MANIFEST.json` |
| `raw.returns` | `600` | `56,905` | Matches `MANIFEST.json` |
| `oltp.order_line` | `10,000` | `1,000,000` | Matches `MANIFEST.json` (`pos + online`) |
| `oltp.sales_order` | `4,998` | `499,879` | Matches `MANIFEST.json` |
| `oltp.return_item` | `600` | `56,905` | Matches `MANIFEST.json` |
| `oltp.customer` | `2,000` | `100,000` | Matches `MANIFEST.json` (`500` `VIP` transitions in Batch 2) |
| `oltp.product` | `200` | `5,000` | Matches `MANIFEST.json` |
| `oltp.store` | `9` | `9` | Matches `MANIFEST.json` |
| `oltp.customer_segment_history` | `2,500` | `100,500` | Matches `INITIAL` + `CHANGE` (`effective_ts < period_end`) |
| `stg.sales_line` (`status <> 'VALID'`) | `0` | `0` | Clean dataset (`0` rejected/duplicate) |
| `stg.return_item` (`status <> 'VALID'`) | `0` | `0` | Clean dataset (`0` rejected/duplicate) |

### Automated Test & Evidence Artifacts
* `tests/ingest/test_fixture.py`: Verifies isolated execution in `retail_fixture` (`1` `VALID`, `1` `DUPLICATE`, `3` `REJECTED`) with zero side effects on `retail_dev`.
* `tests/ingest/test_idempotency_and_acid.py`: Verifies out-of-order batch rejection, mid-transaction rollback atomicity, re-run idempotency, `CHECK` constraint enforcement, and `raw.*` `UPDATE` trigger protection.
* `tests/ingest/test_manifest.py`: Verifies end-to-end `dev` execution across Batches `1 -> 2 -> 3` against all `MANIFEST.json` entity counts and Batch 2 `VIP` segment transitions.
* `tests/ingest/test_validation_rules.py`: Verifies every sales and return rejection code in priority order, including both `POS` and `ONLINE` `CHANNEL_MISMATCH` directions and cross-row cumulative return quantity limits.
* Evidence logs archived in `docs/evidence/ingest/`: `verify_dev.txt`, `verify_standard.txt`, `pytest_ingest.txt`, `fixture_output.json`, `dev_ingest_runs.log`, `standard_ingest_runs.log`, and `manifest_parity.txt`.
