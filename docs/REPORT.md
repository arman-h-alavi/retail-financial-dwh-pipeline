# گزارش فنی: سامانهٔ پایش و تحلیل فروش (Retail Financial DWH)

> هر بخش را صاحبش در `docs/0X_*.md` نوشته؛ این فایل آن‌ها را کنار هم می‌گذارد و شواهد را لینک می‌کند.
> وضعیت هر آزمون فقط بر اساس **فایل شاهدِ موجود** نوشته شده؛ هر جا شاهد فقط با فرمان بدلی (mock) یا هنوز تولید نشده، همان گفته شده است (بخش ۸).

## ۱. مقدمه و معماری

هدف: فروش خالص و سود هر کانال، تعلق مرجوعی به دورهٔ فروش، و بازتاب تغییر بخش مشتری در گزارش تاریخی؛ با صحت مالی تا آخرین واحد خرد.

```mermaid
flowchart LR
  F[CSV / JSONL.gz] -->|ingest| RAW[(raw)]
  RAW -->|validate| STG[(stg: وضعیت و دلیل رد)]
  STG --> OLTP[(oltp: مدل نرمال)]
  OLTP -->|transform| DWH[(dwh: Star + SCD2)]
  DWH --> MART[(mart)]
  MART --> API[API و داشبورد]
  RAW -. تطبیق مستقل .-> REC{recon}
  DWH -. تطبیق .-> REC
  AF[Airflow: ingest → validate → transform → reconcile] --- RAW
```

- دو مجموعه: dev (۱۰٬۰۰۰ قلم) و standard (۱٬۰۰۰٬۰۰۰ قلم)، سه Batch بیست‌روزه از ۱ ژانویهٔ ۲۰۲۵؛ هرگز در یک دیتابیس.
- مبالغ عدد صحیح در واحد خرد (`bigint`)؛ تعداد سفارش و مشتری با `COUNT(DISTINCT)`.
- جزئیات: [`05_devops_bench.md`](05_devops_bench.md) (اجرا و زیرساخت).

## ۲. ERD، مدل عملیاتی و ACID
→ [`01_ingest_oltp.md`](01_ingest_oltp.md)؛ شواهد: [`evidence/ingest/`](evidence/ingest/).

## ۳. مدل ابعادی، SCD2 و پرسش‌های تحلیلی
→ [`02_dwh_scd.md`](02_dwh_scd.md)؛ کوئری‌ها: [`evidence/queries/`](evidence/queries/) (q1 تا q4 برای dev و standard، ردگیری `L000002534`).

## ۴. ارکستریشن، Backfill، CDC، مشاهده‌پذیری، RCA، Backup/Restore
→ [`03_orchestration_cdc.md`](03_orchestration_cdc.md)؛ شواهد: [`backfill`](evidence/backfill/)، [`rerun`](evidence/rerun/)، [`cdc`](evidence/cdc/)، [`rca`](evidence/rca/RCA.md)، [`backup`](evidence/backup/).

## ۵. تطبیق مالی، بهینه‌سازی، API و نمودارها
→ [`04_recon_api.md`](04_recon_api.md)؛ شواهد: [`recon`](evidence/recon/)، [`optimization`](evidence/optimization/explain_before_after.txt)، [`dashboard`](evidence/dashboard/)، [`mart`](evidence/mart/snapshot_kpis.txt).

## ۶. استقرار، CI، Kubernetes، Linux/شبکه و بنچمارک
→ [`05_devops_bench.md`](05_devops_bench.md). خلاصه:

| موضوع | چه ساخته شد | شاهد |
|---|---|---|
| Docker/Compose | Postgres 16.6 با `wal_level=logical`، Healthcheck، Volume، Tag ثابت، پورت‌ها فقط `127.0.0.1`، منابع ثابت؛ سرویس‌های `etl`، `api`، `test` و Airflow (LocalExecutor) | `docker-compose.yml`، `docker/` |
| CI | `ci.yml`: hygiene، ruff، دادهٔ dev، Postgres، pytest، اجرای کل مسیر، `docker build` | [`evidence/ci/`](evidence/ci/) |
| Kubernetes | kind: Postgres + API با Probe | [`evidence/k8s/`](evidence/k8s/) |
| Linux/شبکه | `run_pipeline.sh` با کدهای خروج، جدول پورت/DNS، خطای اتصال و Permission | [`evidence/linux/`](evidence/linux/) |
| بنچمارک | زمان، نرخ، CPU، حافظه، دیسک؛ ۳ اجرا؛ مقایسهٔ `work_mem` | [`evidence/bench/`](evidence/bench/) |

## ۷. جدول ۷ آزمون پذیرش

«شاهد» یعنی فایل در ریپو هست؛ ستون «نوع» می‌گوید با فرمان واقعی تیم تولید شده یا با فرمان بدلی.

| # | آزمون | dev | standard | نوع شاهد |
|---|---|---|---|---|
| ۱ | شمارش raw و oltp = Manifest | [`manifest_parity.txt`](evidence/ingest/manifest_parity.txt)، [`dev_ingest_runs.log`](evidence/ingest/dev_ingest_runs.log) | [`standard_ingest_runs.log`](evidence/ingest/standard_ingest_runs.log)، [`verify_standard.txt`](evidence/ingest/verify_standard.txt) | واقعی |
| ۲ | Fixture: ۱ معتبر، ۱ تکراری، ۳ ردشده | [`fixture_output.json`](evidence/ingest/fixture_output.json) | وابسته به مجموعه نیست (همان Fixture) | واقعی |
| ۳ | اجرای مجدد Batch دوم بدون تغییر | [`rerun/direct-mock/dev`](evidence/rerun/direct-mock/dev/result.txt) | [`rerun/direct-mock/standard`](evidence/rerun/direct-mock/standard/result.txt) | **فرمان بدلی** (باید با فرمان واقعی تکرار شود) |
| ۴ | تطبیق مالی `diff = 0` (کل، کانال، Batch) | [`recon_batch1..3`](evidence/recon/) | [`recon_standard_batch3.txt`](evidence/recon/recon_standard_batch3.txt) | واقعی |
| ۵ | ۵۰۰ تغییر مشتری بدون همپوشانی (SCD2) | [`q4_…_dev.txt`](evidence/queries/q4_sales_by_customer_version_dev.txt) + `tests/dwh` | [`q4_…_standard.txt`](evidence/queries/q4_sales_by_customer_version_standard.txt) | واقعی |
| ۶ | قطع ETL و بازیابی با Backfill | [`backfill/direct-mock/dev`](evidence/backfill/direct-mock/dev/result.txt) | [`backfill/direct-mock/standard`](evidence/backfill/direct-mock/standard/result.txt) | **فرمان بدلی** (باید با فرمان واقعی تکرار شود) |
| ۷ | CDC: INSERT/UPDATE/DELETE با Logical Decoding | [`cdc/summary.txt`](evidence/cdc/summary.txt) | همان (روی `retail_lab`) | واقعی |

## ۸. محدودیت‌ها و کارهای انجام‌نشده (صادقانه)

- **آزمون‌های ۳ و ۶:** شواهد موجود با فرمان بدلی (stage double) تولید شده‌اند و درستی اعداد مالی را ثابت نمی‌کنند؛ لازم است با فرمان‌های واقعی (`--engine airflow` یا `direct` بدون `--mock`) روی پشتهٔ Compose دوباره اجرا و جایگزین شوند (راهنما: `docs/03_orchestration_cdc.md` بخش ۱۴).
- **شواهد بخش ۶:** پوشه‌های `ci`، `k8s`، `linux` و `bench` تا اجرای `make ports`، `make linux-error`، `make k8s`، `make bench` و ثبت اجرای CI فقط `README` دارند.
- **Parquet و Spark:** مقایسهٔ CSV.gz/Parquet و Spark (امتیازی) انجام نشد؛ به‌جایش مقایسهٔ تنظیم `work_mem` آمده است.
- **Python 3.11** طبق قرارداد؛ Airflow 2.10.5 روی نسخه‌های جدیدتر پشتیبانی نمی‌شود.
- **Docker Hub** از برخی شبکه‌ها بسته است؛ راه Mirror در `k8s/README.md`.
- **اتصال تیم:** `run_pipeline.sh` با کد واقعی هر چهار نفر روی دادهٔ dev (۳ Batch، ۱۲ مرحله) از ابتدا تا انتها و با تأیید دیتابیس اجرا شد؛ روی standard و داخل Docker هنوز اجرا نشده است.
