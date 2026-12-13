انبار دادهٔ فروش چندکاناله و تطبیق مالی (Retail Financial DWH)

پیاده‌سازی کامل خط لولهٔ مهندسی داده برای یک فروشگاه خرده‌فروشی با ۸ شعبه حضوری (POS) و یک کانال آنلاین (ONLINE)؛ شامل دریافت داده‌های خام، اعتبارسنجی، مدل عملیاتی نرمال، مدل ابعادی با تغییرات تاریخی مشتری (SCD Type 2)، تطبیق مالی دقیق در واحد خرد (bigint)، ارکستریشن دسته‌ای با Airflow، آزمایشگاه CDC، و سرویس API و داشبورد تحلیلی.

۱. معماری و مسیر جریان داده

فایل‌های خام (CSV.gz / JSONL.gz)
   │  (بررسی SHA-256 با MANIFEST.json)
   ▼
[ raw ]   کپی دست‌نخورده و تغییرناپذیر فایل‌ها (همه ستون‌ها text)
   │
   ▼
[ stg ]   اعتبارسنجی جامع و ثبت وضعیت (VALID / DUPLICATE / REJECTED) + کد دلیل رد
   │
   ▼
[ oltp ]  مدل عملیاتی نرمال (3NF) با کلیدها، قیدهای یکپارچگی و تاریخچه تغییر بخش مشتری
   │
   ▼
[ dwh ]   مدل ابعادی (Star Schema) با کلیدهای جایگزین (SK) و SCD Type 2 روی مشتری
   │
   ▼
[ mart ]  اسکیمای تحلیلی بهینه‌شده برای گزارش‌گیری سریع
   │
   ▼
[ API & Dashboard ]  سرویس FastAPI (فقط‌خواندنی) + داشبورد تحلیلی (حداقل ۳ نمودار)


ارکستریشن: Apache Airflow (با LocalExecutor) کل مراحل را به‌صورت دسته‌ای (Batch به Batch: 01، 02، 03) اجرا و مدیریت می‌کند.

استک فنی ثابت (نسخه‌ها در requirements.txt و docker-compose.yml قفل شده‌اند):

PostgreSQL 16.6 (تنظیم‌شده روی UTC و wal_level=logical)

Python 3.11+ به همراه psycopg 3.2.3 (SQL صریح بدون ORM)

Apache Airflow 2.10.5 (LocalExecutor)

FastAPI 0.115.6 + Uvicorn 0.32.1

Pytest 8.3.4 و Ruff 0.8.4

۲. راه‌اندازی سریع (Quick Start — ۵ دقیقه)

الف) پیش‌نیازها و نصب محیط پایتون

python -m venv .venv
source .venv/bin/activate          # در ویندوز: .venv\Scripts\activate
pip install -r requirements.txt
pip install -e .


نکته برای کاربران ویندوز: اسکریپت‌های Bash نیاز به پایان خط LF دارند (در .gitattributes تنظیم شده است). پیش از Clone کردن، git config --global core.autocrlf false را اجرا کنید یا پروژه را داخل WSL2 بالا بیاورید.

ب) تنظیم متغیرهای محیطی

cp .env.example .env


مقادیر رمزهای عبور (PGPASSWORD، API_PGPASSWORD، POSTGRES_PASSWORD، AIRFLOW_ADMIN_PASSWORD و AIRFLOW_WEBSERVER_SECRET_KEY) را در فایل .env تنظیم کنید. فایل .env هرگز نباید Commit شود.

ج) آماده‌سازی داده‌ها (هرگز در Git ذخیره نمی‌شوند)

دو مجموعه دادهٔ کاملاً مستقل وجود دارد که در پوشه‌های جداگانه قرار می‌گیرند و هرگز در یک دیتابیس مخلوط نمی‌شوند:

data/dev/: مجموعه آزمایشی (10,000 قلم فروش، 600 مرجوعی)

data/standard/: مجموعه استاندارد مبنای ارزیابی (1,000,000 قلم فروش، 56,905 مرجوعی)

روش اول (کپی از بسته پروژه): پوشه‌های dev و standard را مستقیماً داخل data/ کپی کنید.

روش دوم (تولید قطعی با Seed ثابت 42):

python tools/generate.py retail --rows 10000   --seed 42 --out data/dev
python tools/generate.py retail --rows 1000000 --seed 42 --out data/standard


بررسی سلامت و هش فایل‌ها در برابر MANIFEST.json:

python tools/verify_integrity.py data/dev
python tools/verify_integrity.py data/standard


د) بالا آوردن دیتابیس و اجرای تست‌ها

make up          # اجرای کانتینر Postgres روی 127.0.0.1:5432 + ساخت دیتابیس‌ها، نقش‌ها و اسکیماها
make test        # اجرای تست‌های واحد و یکپارچه روی میزبان
make test-docker # اجرای تست‌ها داخل کانتینر ایزوله


۳. اجرای خط لوله داده (ETL & Reconciliation)

انتخاب مجموعه داده از طریق متغیر DATASET (dev یا standard) انجام می‌شود. دیتابیس‌های مجزا (retail_dev، retail_standard، retail_fixture، retail_lab و airflow) به‌صورت خودکار هنگام اولیه شدن Postgres ساخته می‌شوند.

اجرای کامل ۳ Batch (مراحل init → ingest → validate → transform → reconcile)

# اجرا روی محیط میزبان (Host)
make run DATASET=dev
make run DATASET=standard

# اجرا داخل کانتینر یک‌بارمصرف etl
make run-docker DATASET=dev
make run-docker DATASET=standard


اجرای گام‌به‌گام دستورات ماژول‌ها (برای توسعه و دیباگ)

export DATASET=dev

# ۱. ساخت جداول هر لایه (Idempotent)
python -m retail.ingest init
python -m retail.dwh init
python -m retail.mart init

# ۲. اجرای دسته‌ای به ترتیب ۱، ۲، ۳
for b in 1 2 3; do
  python -m retail.ingest load --batch $b
  python -m retail.ingest validate --batch $b
  python -m retail.dwh load --batch $b
  python -m retail.mart refresh
  python -m retail.recon run --batch $b
done

# ۳. آزمون ایزوله Fixture (در دیتابیس جداگانه retail_fixture)
python -m retail.ingest fixture


اتصال مستقیم به دیتابیس با psql

make psql DATASET=dev


۴. ارکستریشن با Apache Airflow

Airflow با LocalExecutor تنظیم شده و پوشه ریپو به‌صورت زنده در /opt/airflow/repo مانت می‌شود (بنابراین با تغییر در کدها یا DAGها نیازی به Build مجدد Image نیست).

make up           # ابتدا Postgres باید سالم (Healthy) باشد
make airflow-up   # ساخت Image، اجرای airflow-init و بالا آوردن webserver و scheduler


آدرس رابط کاربری: http://127.0.0.1:8080 (نام کاربری و رمز عبور از .env)

نام DAGها:

retail_batch_pipeline_dev

retail_batch_pipeline_standard

اجرای دستورات CLI ایرفلو (مانند Backfill):

make airflow-cli CMD="airflow dags list"
# اجرای مجدد (Backfill) فقط Batch دوم:
make airflow-cli CMD="airflow dags backfill -s 2025-01-21 -e 2025-01-22 --reset-dagruns retail_batch_pipeline_dev"


توقف سرویس‌های Airflow:

make airflow-down


هشدار: هرگز متغیر RETAIL_OPS_MOCK را در سرویس‌های عملیاتی تنظیم نکنید. در صورت محدودیت حافظه (RAM)، سرویس‌های Airflow، آزمایشگاه CDC و بنچمارک را همزمان اجرا نکنید.

۵. سرویس API و داشبورد تحلیلی

سرویس API با نقش فقط‌خواندنی (retail_ro) به دیتابیس متصل می‌شود و فقط روی 127.0.0.1:8000 در دسترس است.

# اجرا با Docker Compose
docker compose --profile api up -d --build api

# یا اجرا روی میزبان
DATASET=dev uvicorn retail.api.main:app --host 127.0.0.1 --port 8000


Endpointهای کلیدی

GET /health: بررسی سلامت سرویس، دیتابیس و آخرین اجرای موفق (200 OK یا 503 Service Unavailable)

GET /api/v1/kpi/summary?date_from=2025-01-01&date_to=2025-03-01&channel=POS: شاخص‌های کلیدی مالی (همه مبالغ به صورت عدد صحیح واحد خرد _minor)

GET /api/v1/kpi/by-category?...: تفکیک شاخص‌ها بر اساس دسته‌بندی کالا

GET /api/v1/kpi/timeseries?...: روند روزانه فروش خالص به تفکیک کانال

GET /api/v1/kpi/return-rate?...&group_by=channel|category|batch: نرخ مرجوعی مبتنی بر گروه سفارش (Cohort)

GET /dashboard: داشبورد تعاملی آفلاین شامل حداقل ۳ نمودار تحلیلی

۶. آزمون‌های پذیرش و شواهد اجرایی (docs/evidence/)

تمامی سناریوهای پذیرش پروژه، آزمایشگاه‌ها و بنچمارک‌ها از طریق Makefile قابل بازتولید هستند و خروجی آن‌ها در docs/evidence/ ذخیره می‌شود:

دستور make

شرح عملیات و آزمون

مسیر ذخیره شواهد

make lint

بررسی کیفیت و استاندارد کد با ruff

—

make hygiene

اطمینان از عدم وجود فایل داده، فایل حجیم یا Secret در Git

—

make ports

اثبات اینکه پورت Postgres فقط روی 127.0.0.1 باز است

docs/evidence/linux/ports.txt

make linux-error

شبیه‌سازی، تشخیص و رفع خطای اتصال و دسترسی در لینوکس

docs/evidence/linux/

make k8s

اجرای Job اعتبارسنجی داده روی خوشه محلی Kubernetes (kind)

docs/evidence/k8s/

make bench

اجرای بنچمارک تکرارپذیر (BENCH_REPS=3) و مقایسه فرمت/تنظیم

docs/evidence/bench/

اسکریپت‌های عملیاتی و آزمایشگاهی دیگر

تطبیق مالی مستقل (raw در برابر dwh):

python -m retail.recon run --batch 3
python -m retail.recon report


ردگیری یک رکورد از Raw تا KPI (برای دفاع):

psql -U retail_etl -d retail_dev -v line_id="'L000002534'" -f scripts/trace_record.sql


آزمایشگاه CDC (با پلاگین test_decoding در دیتابیس retail_lab):

bash cdc_lab/run_lab.sh


آزمون اجرای مجدد (Idempotency) و بازیابی با Backfill:

bash scripts/test_rerun_batch2.sh
bash scripts/test_interrupt_backfill.sh


پشتیبان‌گیری و بازیابی (pg_dump / pg_restore):

bash scripts/backup_restore.sh


۷. ساختار مخزن و تقسیم مسئولیت‌های تیم

retail-financial-dwh-pipeline/
├── Makefile, pyproject.toml, requirements.txt, .env.example   # زیرساخت و تنظیمات پایه (نفر ۵)
├── docker-compose.yml, docker/                                # کانتینرها و اسکریپت initdb (نفر ۵)
├── .github/workflows/                                         # پایپ‌لاین CI و بررسی بهداشت ریپو (نفر ۵)
├── k8s/, bench/                                               # مانیفست‌های Kubernetes و بنچمارک (نفر ۵)
├── tools/                                                     # مولد داده و بررسی یکپارچگی Manifest (نفر ۵)
├── data/                                                      # داده‌های dev و standard (در Git نیست)
├── sql/
│   ├── 00_common.sql                                          # اسکیماها و جداول ops (نفر ۵)
│   ├── 10_raw.sql, 11_stg.sql, 12_oltp.sql                    # DDL لایه‌های عملیاتی (نفر ۱)
│   ├── 20_dwh.sql, queries/                                   # DDL انبار داده، SCD2 و ۴ کوئری تحلیلی (نفر ۲)
│   ├── 40_mart.sql, recon/                                    # اسکیمای تحلیلی و کوئری‌های تطبیق مالی (نفر ۴)
│   └── 90_cdc_lab.sql                                         # جدول آزمایشگاه CDC (نفر ۳)
├── src/retail/
│   ├── common/                                                # ماژول‌های مشترک config, db, summary (نفر ۵)
│   ├── ingest/                                                # دریافت فایل، اعتبارسنجی و بارگذاری OLTP (نفر ۱)
│   ├── dwh/                                                   # ساخت ابعاد، SCD2 و جداول Fact (نفر ۲)
│   ├── ops/                                                   # ثبت وضعیت اجرا و گزارش‌گیری پایپ‌لاین (نفر ۳)
│   └── recon/, mart/, api/                                    # تطبیق مالی، بازسازی Mart و FastAPI (نفر ۴)
├── dags/, cdc_lab/                                            # DAGهای Airflow و اسکریپت آزمایشگاه CDC (نفر ۳)
├── scripts/                                                   # اسکریپت‌های عملیاتی، ردگیری، تست و بازیابی (تیمی)
├── tests/                                                     # تست‌های واحد و یکپارچه تمامی بخش‌ها (تیمی)
└── docs/
    ├── 01_ingest_oltp.md ... 05_devops_bench.md               # مستندات فنی هر عضو تیم
    ├── REPORT.md                                              # گزارش جامع فنی و جدول آزمون‌های پذیرش
    ├── DEFENSE.md                                             # برنامه و سناریوی دفاع پروژه
    └── evidence/                                              # خروجی‌ها، لاگ‌ها و اسکرین‌شات‌های مستند
