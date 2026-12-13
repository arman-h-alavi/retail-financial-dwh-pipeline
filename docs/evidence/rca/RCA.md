# RCA · شکست `ingest` در Batch دوم به علت مغایرت SHA-256 فایل POS

| مورد | مقدار |
| --- | --- |
| نوع رخداد | خطای **کنترل‌شده** برای تمرین تحلیل علت ریشه‌ای روی خط لولهٔ واقعی |
| تاریخ اجرا | ۲۰۲۶‑۱۲‑۱۲ (UTC) |
| مجموعه‌ها | `dev` و `standard` |
| محیط اجرا | Linux (Ubuntu 24.04)، PostgreSQL 16.6 (کلاینت 16.16)، Python 3.12.3، Apache Airflow 2.10.5 (`LocalExecutor`)، حالت تیمی واقعی (بدون `--mock`) |
| فرمان تکرار | `DATASET=dev python -m retail.ops.acceptance rca` و `DATASET=standard python -m retail.ops.acceptance rca` |
| شواهد | [airflow-team/dev](airflow-team/dev/) · [airflow-team/standard](airflow-team/standard/) |

**محدودهٔ این اجرا.** این سناریو پس از ادغام کد همهٔ اعضای تیم، بدون `--mock` و با موتور پیش‌فرض `airflow` اجرا شد: Airflow واقعی (`airflow dags backfill` با `LocalExecutor` و `retries=2`, `retry_delay=30s`) فرمان‌های واقعی مراحل (`retail.ingest load|validate` نفر ۱، `retail.dwh load` نفر ۲، و `retail.mart refresh` و `retail.recon run` نفر ۴) را از طریق `retail.ops.run_stage` اجرا کرد.

## نشانه

- اجرای Batch دوم (`backfill__2025-01-21T00:00:00+00:00`) در وضعیت `failed` متوقف شد (`damaged_batch2.batch2.state.txt`). مرحلهٔ `ingest` شکست خورد و Taskهای پایین‌دستی (`validate`، `transform` و `reconcile`) در آن اجرا شروع نشدند.
- هر سه تلاش Airflow برای `ingest` (اجرای اول و دو تکرار با فاصلهٔ ۳۰ ثانیه) با **همان** خطای مغایرت SHA-256 شکست خوردند؛ پس خطا گذرا نبود.
- گزارش وضعیت (`failure_pipeline_status.txt`) برای Batch دوم این ردیف را نشان داد:

  ```
  2      ingest     FAILED   0.184086  -     -      -         -          2026-12-12 17:03:21  2026-12-12 17:02:09  backfill__2025-01-21T00:00:00+00:00  Missing or invalid JSON summary on the last stdout line | Command e...
  ```

  گزارش پیام را در ۷۰ نویسه کوتاه می‌کند؛ متن کامل علت در `failed_ingest_attempts.tsv` و لاگ هر تلاش Airflow ثبت شده است.

- تا وقتی Batch دوم ناتمام (`failed`) است، دروازهٔ ترتیب Airflow اجازهٔ شروع Batch سوم را نمی‌دهد (این رفتار در آزمون قطع واقعی ثبت شده است: `../backfill/airflow-team/<dataset>/blocked_ingest_attempts.tsv`).

## لاگ

گزیدهٔ لاگ اولین تلاش ناموفق Airflow در `airflow-team/dev/damaged_batch2.run_id=backfill__2025-01-21T00_00_00_00_00.attempt=5.txt` (مجموعهٔ `dev`):

```
Running command: ['/usr/bin/bash', '-c', '... exec python -m retail.ops.run_stage --stage ingest --batch "$BATCH_ID" --require-previous-batch -- python -m retail.ingest load --batch "$BATCH_ID"']
[retail.ingest load] ERROR: SHA-256 mismatch for pos_batch_02.csv.gz: expected d79438c6dc4a0c4f4b6ee67a8587e285d14f04bf02e80ef13561eec622a943fb, got 99c068d10476eb155b4c189fda6f3d510d105c373dbe3df5c2bacb048ea0b3c0
ingest batch 2: Missing or invalid JSON summary on the last stdout line | Command exited with code 1 | stderr: [retail.ingest load] ERROR: SHA-256 mismatch for pos_batch_02.csv.gz: expected d79438c6dc4a0c4f4b6ee67a8587e285d14f04bf02e80ef13561eec622a943fb, got 99c068d10476eb155b4c189fda6f3d510d105c373dbe3df5c2bacb048ea0b3c0
Command exited with return code 1
Marking task as UP_FOR_RETRY. dag_id=retail_batch_pipeline_dev, task_id=ingest, run_id=backfill__2025-01-21T00:00:00+00:00
```

خط اول خروجی، stderr فرمان واقعی `python -m retail.ingest load --batch 2` است که پیش از باز کردن فایل فشرده یا درج هر ردیف در `raw`، مغایرت SHA-256 را تشخیص داده و با کد ۱ خارج شده است؛ خط دوم پیامی است که `retail.ops.run_stage` در تراکنش مستقل داخل `ops.pipeline_run` ثبت کرده است. تلاش‌های دوم و سوم (`attempt=6` و `attempt=7`) دقیقاً همین خروجی را داشتند. ردیف‌های ثبت‌شده در `ops.pipeline_run` (`failed_ingest_attempts.tsv`؛ شمارهٔ `run_id` در هر دو مجموعهٔ `dev` و `standard` یکسان است):

| `run_id` | `status` | `triggered_by` | `message` |
| --- | --- | --- | --- |
| 25 | `FAILED` | `backfill__2025-01-21T00:00:00+00:00` | `Missing or invalid JSON summary on the last stdout line \| Command exited with code 1 \| stderr: [retail.ingest load] ERROR: SHA-256 mismatch for pos_batch_02.csv.gz: expected …, got …` |
| 26 | `FAILED` | همان | همان |
| 27 | `FAILED` | همان | همان |

هش‌های ثبت‌شده در `hashes.txt`:

| مجموعه | مقدار Manifest (`expected`) | فایل خراب (`damaged`) | فایل ترمیم‌شده (`repaired`) |
| --- | --- | --- | --- |
| `dev` | `d79438c6dc4a0c4f4b6ee67a8587e285d14f04bf02e80ef13561eec622a943fb` | `99c068d10476eb155b4c189fda6f3d510d105c373dbe3df5c2bacb048ea0b3c0` | `d79438c6dc4a0c4f4b6ee67a8587e285d14f04bf02e80ef13561eec622a943fb` |
| `standard` | `2522983c73947b354dd34bbf2e30020644774c11af120bf1d7caa378e7d21d92` | `3a041e4fe4532ab3a3a03f5531e8aec3b37bf87a123ed439f890c171238b6626` | `2522983c73947b354dd34bbf2e30020644774c11af120bf1d7caa378e7d21d92` |

آزمون فقط وقتی ادامه می‌دهد که هش فایل خراب در پیام `ops.pipeline_run` یا لاگ **هر سه** تلاش دیده شود؛ شکست به هر علت دیگری (مثلاً خطای اتصال یا `BadGzipFile`) آزمون را ناموفق می‌کند.

## علت ریشه‌ای

زنجیرهٔ علت‌ها:

1. DagRun مربوط به Batch دوم شکست خورد، چون Task `ingest` در هر سه تلاش با کد خروج ۱ تمام شد.
2. `python -m retail.ingest load --batch 2` با کد ۱ خارج شد، چون SHA-256 فایل `pos_batch_02.csv.gz` با مقدار ثبت‌شده در `MANIFEST.json` برابر نبود.
3. هش برابر نبود، چون یک بایت از وسط فایل فشرده تغییر کرده بود (در این تمرین: XOR بایت میانی با `0xFF` روی یک **کپی** موقت از پوشهٔ داده).
4. Retry خودکار Airflow کمکی نکرد، چون ورودی هر سه تلاش همان فایل خراب بود.

پس علت ریشه‌ای خرابی فایل ورودی در مسیر تحویل است، نه خطای کد ETL یا دیتابیس. بررسی یکپارچگی پیش از باز کردن فایل و پیش از هر نوشتنی در دیتابیس انجام شد: `rows_in` تلاش‌های ناموفق `NULL` است و هیچ ردیفی از فایل خراب وارد `raw`، `stg`، `oltp`، `dwh` یا `mart` نشد.

## اصلاح

- فایل خراب با نسخهٔ سالم از بستهٔ دادهٔ اصلی جایگزین شد.
- SHA-256 نسخهٔ جایگزین دوباره با `MANIFEST.json` سنجیده شد؛ مقدار `repaired` در `hashes.txt` برای هر دو مجموعه با `expected` برابر است.
- هیچ تغییری در کد یا دادهٔ دیتابیس لازم نبود. فایل‌های اصلی `DATA_DIR` در تمام مدت دست‌نخورده ماندند، چون دست‌کاری فقط روی کپی موقت اعمال شده بود.

## آزمون مجدد

پس از جایگزینی فایل سالم، فقط Batch دوم با `airflow dags backfill --start-date 2025-01-21T00:00:00+00:00 --end-date 2025-01-21T00:00:00+00:00 --reset-dagruns --yes` دوباره اجرا شد و فایل‌ها از `DATA_DIR` اصلی خوانده شدند:

- هر چهار مرحلهٔ واقعی (`ingest → validate → transform [dwh load + mart refresh] → reconcile`) در اولین تلاش `SUCCESS` شدند (`repaired_batch2.txt`): شمارش ثبت‌شده برای `ingest`، `validate` و `transform` برابر `rows_in=3559` (`rows_valid=3559, rows_rejected=0, rows_duplicate=0`) در `dev` و `rows_in=353444` (`rows_valid=353444, rows_rejected=0, rows_duplicate=0`) در `standard` بود و `reconcile` بدون اختلاف مالی پایان یافت.
- وضعیت DagRun مربوط به Batch دوم در Airflow به `success` برگشت (`repaired_batch2.batch2.state.txt`).
- در `repaired_pipeline_status.txt` آخرین تلاش هر دوازده ترکیب Batch و مرحله `SUCCESS` است.
- فایل `result.txt` در هر دو پوشهٔ `airflow-team/dev/` و `airflow-team/standard/` دارای `result=PASSED` است.

## اقدام پیشگیرانه

1. **بررسی SHA-256 در هر تلاش `ingest` و پیش از هر نوشتن بماند** (قرارداد، بخش ۸.۱). پیام خطا نام فایل و هر دو هش را داشته باشد تا تشخیص از روی `ops.pipeline_run.message` بدون باز کردن فایل ممکن باشد.
2. **بعد از هر انتقال یا کپی فایل‌های داده، یکپارچگی بسته سنجیده شود**، پیش از آنکه DAG فعال شود (از ریشهٔ ریپو؛ اسکریپت در `tools/` است، قرارداد بخش ۵):

   ```bash
   python tools/verify_integrity.py "$DATA_DIR/dev"
   python tools/verify_integrity.py "$DATA_DIR/standard"
   ```

3. **`MANIFEST.json` و فایل‌ها همیشه با هم و به‌عنوان یک بسته تحویل شوند.** فایل داده هرگز جدا از Manifest جایگزین نشود.
4. **`DATA_DIR` در سرویس‌های Airflow فقط‌خواندنی Mount شود** تا هیچ فرمانی نتواند فایل ورودی را تغییر دهد.
5. **خطای یکپارچگی با Retry حل نمی‌شود.** وقتی پیام `ops.pipeline_run` مغایرت هش را نشان می‌دهد، اقدام درست جایگزینی فایل سالم و سپس Backfill همان Batch است (سند اصلی، بخش ۶)، نه تکرار دوبارهٔ اجرا.
