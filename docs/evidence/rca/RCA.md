# RCA · شکست `ingest` در Batch دوم به علت مغایرت SHA-256 فایل POS

| مورد | مقدار |
| --- | --- |
| نوع رخداد | خطای **کنترل‌شده** برای تمرین تحلیل علت ریشه‌ای |
| تاریخ اجرا | ۲۰۲۶‑۱۲‑۰۷ |
| مجموعه‌ها | `dev` و `standard` |
| محیط اجرا | PostgreSQL 16.11، موتور `direct`، حالت بدلی (`--mock`) |
| فرمان تکرار | `DATASET=dev python -m retail.ops.acceptance rca --engine direct --mock` |
| شواهد | [direct-mock/dev](direct-mock/dev/) · [direct-mock/standard](direct-mock/standard/) |

**محدودهٔ این اجرا.** مرحلهٔ `ingest` در این اجرا فرمان بدلی بود. این فرمان SHA-256 فایل‌های واقعی Batch را با `MANIFEST.json` مقایسه می‌کند، ولی `retail.ingest` نفر ۱ نیست و Airflow هم در کار نبود؛ سه تلاش را موتور `direct` با همان تعداد تلاش DAG اجرا کرد. بعد از ادغام، همین سناریو باید بدون `--mock` و با موتور پیش‌فرض (`airflow`) تکرار شود؛ شواهدش در `airflow-team/<dataset>/` نوشته می‌شود.

## نشانه

- Batch دوم تمام نشد. مرحلهٔ `ingest` شکست خورد و `validate`، `transform` و `reconcile` در آن اجرا شروع نشدند.
- هر سه تلاش (اجرای اول و دو تکرار) با **همان** خطا شکست خوردند؛ پس خطا گذرا نبود.
- گزارش وضعیت (`failure_pipeline_status.txt`) برای Batch دوم این ردیف را نشان داد:

  ```
  2      ingest     FAILED   ...  MOCK stage double: SHA-256 mismatch for pos_batch_02.csv.gz: expect...
  ```

  گزارش پیام را کوتاه می‌کند؛ متن کامل در `failed_ingest_attempts.tsv` است. پیشوند `MOCK stage double:` نشان می‌دهد که این تلاش را فرمان بدلی اجرا کرده است.

- تا وقتی Batch دوم ناتمام است، دروازهٔ ترتیب اجازهٔ شروع Batch سوم را نمی‌دهد (این رفتار در آزمون قطع ثبت شده است: `../backfill/direct-mock/<dataset>/blocked_ingest_attempts.tsv`).

## لاگ

خروجی اولین تلاش در `damaged_batch2.txt` (مجموعهٔ `dev`؛ در خلاصهٔ JSON و خط پیام wrapper، هش‌ها و چند فیلد برای خوانایی با «…» کوتاه شده‌اند):

```
[batch 2 ingest attempt 1]
$ python -m retail.ops.run_stage --stage ingest --batch 2 --require-previous-batch -- python -m retail.ops.mock_stage ingest
SHA-256 mismatch for pos_batch_02.csv.gz: expected d79438c6dc4a0c4f4b6ee67a8587e285d14f04bf02e80ef13561eec622a943fb, got 99c068d10476eb155b4c189fda6f3d510d105c373dbe3df5c2bacb048ea0b3c0
{"stage": "ingest", "dataset": "dev", "batch_id": 2, "status": "FAILED", "rows_in": null, …, "message": "MOCK stage double: SHA-256 mismatch for pos_batch_02.csv.gz: expected d79438c6…, got 99c068d1…"}
ingest batch 2: MOCK stage double: SHA-256 mismatch for pos_batch_02.csv.gz: expected d79438c6…, got 99c068d1… | Command exited with code 1
exit_code=1
```

خط اول بعد از فرمان، stderr فرمان `ingest` است؛ خط دوم خلاصهٔ JSON آن (آخرین خط stdout) و خط سوم پیامی که wrapper در `ops.pipeline_run` ثبت کرده است. تلاش دوم و سوم همین خروجی را داشتند. ردیف‌های ثبت‌شده در `ops.pipeline_run` (`failed_ingest_attempts.tsv`؛ شماره‌ها در هر دو مجموعه یکسان‌اند):

| `run_id` | `status` | `triggered_by` | `message` |
| --- | --- | --- | --- |
| 26 | `FAILED` | `direct__2025-01-21T00:00:00+00:00` | `MOCK stage double: SHA-256 mismatch for pos_batch_02.csv.gz: expected …, got … \| Command exited with code 1` |
| 27 | `FAILED` | همان | همان |
| 28 | `FAILED` | همان | همان |

هش‌های ثبت‌شده در `hashes.txt`:

| مجموعه | مقدار Manifest (`expected`) | فایل خراب (`damaged`) |
| --- | --- | --- |
| `dev` | `d79438c6dc4a0c4f4b6ee67a8587e285d14f04bf02e80ef13561eec622a943fb` | `99c068d10476eb155b4c189fda6f3d510d105c373dbe3df5c2bacb048ea0b3c0` |
| `standard` | `2522983c73947b354dd34bbf2e30020644774c11af120bf1d7caa378e7d21d92` | `3a041e4fe4532ab3a3a03f5531e8aec3b37bf87a123ed439f890c171238b6626` |

آزمون فقط وقتی ادامه می‌دهد که هش فایل خراب در پیام یا لاگ **هر سه** تلاش دیده شود؛ شکست به هر علت دیگری (مثلاً قطع اتصال) آزمون را ناموفق می‌کند.

## علت ریشه‌ای

زنجیرهٔ علت‌ها:

1. Batch دوم شکست خورد، چون `ingest` با کد خروج ۱ تمام شد.
2. `ingest` شکست خورد، چون SHA-256 فایل `pos_batch_02.csv.gz` با مقدار ثبت‌شده در `MANIFEST.json` برابر نبود.
3. هش برابر نبود، چون یک بایت از وسط فایل فشرده تغییر کرده بود (در این تمرین: XOR بایت میانی با `0xFF` روی یک **کپی** از فایل).
4. Retry کمکی نکرد، چون ورودی هر سه تلاش همان فایل خراب بود.

پس علت ریشه‌ای خرابی فایل ورودی در مسیر تحویل است، نه خطای کد یا دیتابیس. بررسی یکپارچگی پیش از هر نوشتنی انجام شد: `rows_in` تلاش‌های ناموفق `NULL` است و هیچ ردیفی از فایل خراب وارد دیتابیس نشد.

## اصلاح

- فایل خراب با نسخهٔ سالم جایگزین شد.
- SHA-256 نسخهٔ جایگزین دوباره با Manifest سنجیده شد؛ مقدار `repaired` در `hashes.txt` با `expected` برابر است.
- هیچ تغییری در کد یا دادهٔ دیتابیس لازم نبود. فایل‌های اصلی `DATA_DIR` در تمام مدت دست‌نخورده ماندند، چون خرابی فقط روی کپی موقت اعمال شده بود.

## آزمون مجدد

فقط Batch دوم دوباره اجرا شد و فایل‌ها از `DATA_DIR` اصلی خوانده شدند:

- هر چهار مرحله در اولین تلاش `SUCCESS` شدند (`repaired_batch2.txt`). `ingest` این بار `rows_in=3559` برای `dev` و `rows_in=353444` برای `standard` گزارش کرد.
- وضعیت اجرای Batch دوم `success` است (`repaired_batch2.batch2.state.txt`).
- در `repaired_pipeline_status.txt` آخرین تلاش هر دوازده ترکیب Batch و مرحله `SUCCESS` است.
- `result.txt` هر دو مجموعه `result=PASSED` است.

## اقدام پیشگیرانه

1. **بررسی SHA-256 در هر تلاش `ingest` و پیش از هر نوشتن بماند** (قرارداد، بخش ۸.۱). پیام خطا نام فایل و هر دو هش را داشته باشد تا تشخیص بدون باز کردن فایل ممکن باشد.
2. **بعد از هر انتقال یا کپی فایل‌های داده، یکپارچگی بسته سنجیده شود**، پیش از آنکه DAG فعال شود (از ریشهٔ ریپو؛ اسکریپت در `tools/` است، قرارداد بخش ۵):

   ```bash
   python tools/verify_integrity.py "$DATA_DIR/dev"
   python tools/verify_integrity.py "$DATA_DIR/standard"
   ```

3. **`MANIFEST.json` و فایل‌ها همیشه با هم و به‌عنوان یک بسته تحویل شوند.** فایل داده هرگز جدا از Manifest جایگزین نشود.
4. **`DATA_DIR` در سرویس‌های Airflow فقط‌خواندنی Mount شود** تا هیچ فرمانی نتواند فایل ورودی را تغییر دهد.
5. **خطای یکپارچگی با Retry حل نمی‌شود.** وقتی پیام `ops.pipeline_run` مغایرت هش را نشان می‌دهد، اقدام درست جایگزینی فایل و سپس Backfill همان Batch است (سند اصلی، بخش ۶)، نه تکرار دوبارهٔ اجرا.
