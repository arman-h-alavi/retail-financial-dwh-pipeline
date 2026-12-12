# برنامهٔ دفاع (۱۰ تا ۱۵ دقیقه)

## ۱. چک‌لیست محیط (قبل از شروع)
- [ ] `make up`؛ `docker compose ps` همه Healthy
- [ ] دادهٔ dev و standard در `data/` و `python tools/verify_integrity.py data/dev` و `data/standard` سبز
- [ ] دیتابیس‌های `retail_dev` و `retail_standard` پر (یک بار `make run DATASET=dev` و `DATASET=standard`)
- [ ] API روی `127.0.0.1:8000` و `/health` پاسخ می‌دهد؛ داشبورد باز است
- [ ] Airflow بالا (`make airflow-up`) و هر دو DAG دیده می‌شوند — **Airflow و CDC را هم‌زمان با بنچمارک روشن نکنید**
- [ ] `docs/evidence/` و `docs/REPORT.md` باز؛ `scripts/trace_record.sql` آماده
- [ ] یک دیتابیس خالی برای نمایش قطع و Backfill (`scripts/reset_db.sh dev`)
- [ ] اینترنت لازم نیست (پروژه آفلاین است)؛ Image‌ها از قبل Pull شده‌اند

## ۲. سناریو و زمان‌بندی

| دقیقه | چه کسی | چه چیزی نشان می‌دهد |
|---|---|---|
| ۰–۱ | نفر ۵ | هدف، معماری مسیر داده (نمودار `REPORT.md`)، اجرای از صفر با `make up` + `make run DATASET=dev` |
| ۱–۴ | نفر ۱ | مسیر یک رکورد از فایل تا `oltp`، رکورد ردشدهٔ Fixture با دلیلش، ERD، چرا Raw تغییرناپذیر است |
| ۴–۷ | نفر ۲ | **ردگیری یک رکورد:** `scripts/trace_record.sql` با قلم `L000002534` (مشتری `C0000327`، مرجوعی `R000000155`)؛ SCD2 و Idempotency |
| ۷–۹ | نفر ۴ | جدول تطبیق با `diff = 0` در سه سطح، آزمون منفی (تغییر یک واحد خرد)، مقایسهٔ EXPLAIN، داشبورد |
| ۹–۱۲ | نفر ۳ | قطع `transform` در Batch دوم و Backfill، `ops.v_pipeline_status`، سه رخداد CDC |
| ۱۲–۱۴ | نفر ۵ | CI سبز/قرمز، Pod در Kubernetes، جدول بنچمارک، جدول ۷ آزمون پذیرش |
| ۱۴–۱۵ | همه | جمع‌بندی و پرسش‌وپاسخ |

تمرین: یک بار کل سناریو با همهٔ اعضا (به‌ویژه ردگیری رکورد).

## ۳. پرسش‌های محتمل

**نفر ۱ (ingest/OLTP)**
- چرا Raw به‌صورت `text` و بدون تبدیل است؟ ← تا منبع بدون تغییر بماند و خطای تبدیل در `stg` با دلیل ثبت شود.
- چطور `ORPHAN_RETURN` را تشخیص می‌دهید وقتی فروش در Batch قبلی است؟ ← در برابر کل `oltp.order_line`.
- ACID: مثال Atomicity و Consistency از همین پروژه؟

**نفر ۲ (DWH/SCD2)**
- چرا بازهٔ نیم‌باز؟ چرا مرجوعی به نسخهٔ مشتریِ فروش اصلی وصل است؟
- چطور همپوشانی غیرممکن شده؟ ← قید `EXCLUDE USING gist`.
- اجرای مجدد Batch دوم چرا `customer_sk` را عوض نمی‌کند؟

**نفر ۳ (Airflow/CDC)**
- چرا `max_active_runs=1` و دروازهٔ ترتیب Batch؟ تفاوت Backfill و Clear؟
- CDC مبتنی بر Log با Polling چه فرقی دارد؟ چرا Slot رهاشده خطرناک است؟

**نفر ۴ (تطبیق/API)**
- چرا تطبیق «مستقل» است؟ آزمون منفی چه ثابت می‌کند؟
- چرا `customer_count` کل از جمع کانال‌ها کمتر یا مساوی است؟

**نفر ۵ (زیرساخت)**
- چرا پورت دیتابیس فقط روی `127.0.0.1` است؟ (شاهد: `ports.txt`)
- چرا `latest` ممنوع است؟ چرا داده داخل Image نیست؟
- روش اندازه‌گیری بنچمارک و چرا میانهٔ ۳ اجرا؟
- `PGHOST=localhost` در کانتینر چرا کار نمی‌کند؟

## ۴. اگر چیزی خراب شد
- Docker Hub بسته: Mirror در `k8s/README.md`.
- دیتابیس نیمه‌کاره: `bash scripts/reset_db.sh dev` و دوباره `make run DATASET=dev`.
- ویدیو/لاگ شواهد هر بخش در `docs/evidence/` آماده است؛ اگر اجرای زنده نشد، از همان‌ها نشان دهید.
