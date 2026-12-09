# نفر ۳ · ارکستریشن، CDC و عملیات

این سند سهم نفر ۳ را توضیح می‌دهد: DAG چهارمرحله‌ای Airflow، ثبت وضعیت هر تلاش در `ops.pipeline_run`، آزمون‌های پذیرش ۳ و ۶ و ۷، RCA و Backup/Restore. تصمیم‌های طراحی و دلیل هرکدام در بخش ۳ جمع شده‌اند؛ تصمیم‌هایی که فقط به یک ابزار مربوط‌اند (آزمایشگاه CDC، Backup/Restore، Snapshot شاخص‌ها) در بخش همان ابزار آمده‌اند. وضعیت واقعی اجراها و آنچه هنوز باید در محیط تیم اجرا شود در بخش ۸ است. راه‌اندازی بعد از ادغام و فرمان‌های پذیرش در بخش ۱۴ و روال دفاع در بخش ۱۵ آمده است.

## ۱. نقشهٔ فایل‌ها

| مسیر | کار |
| --- | --- |
| `dags/retail_batch_pipeline.py` | کارخانهٔ DAG؛ `retail_batch_pipeline_dev` و `retail_batch_pipeline_standard` را می‌سازد |
| `src/retail/ops/run_stage.py` | پوشش (wrapper) ثبت وضعیت و دروازهٔ ترتیب Batchها |
| `src/retail/ops/views.py` | نصب `ops.v_last_success` و `ops.v_pipeline_status` |
| `src/retail/ops/report.py` | گزارش متنی Batch × مرحله، و بررسی کامل‌بودن اجرای سه Batch با کد خروج (بخش ۵) |
| `src/retail/ops/acceptance.py` | سناریوهای `rerun`، `interrupt`، `rca` و `cleanup` با دو موتور `airflow` و `direct` |
| `src/retail/ops/backup_restore.py` | تمرین Backup/Restore |
| `src/retail/ops/snapshot.py`، `pgtools.py` | Snapshot شاخص‌ها، اثرانگشت جدول‌ها، بررسی نسخهٔ ابزارهای PostgreSQL |
| `src/retail/ops/mock_stage.py` | فرمان بدلی برای تمرین قبل از آماده‌شدن کد تیم (بخش ۷.۴) |
| `src/retail/ops/common_api.py` | توابع بخش ۶ قرارداد (`dataset`، `db_name`، `data_dir`، `connect`، `emit_summary`) روی هر دو شکل `retail.common`: شکل قرارداد و اسکلت فعلی `main` (بخش ۱۲، نفر ۵). همهٔ ماژول‌های `retail.ops` این توابع را از اینجا می‌گیرند |
| `scripts/*.sh` | ورودی‌های قراردادی سه آزمون؛ فقط ماژول‌های بالا را صدا می‌زنند |
| `cdc_lab/run_lab.sh`، `sql/90_cdc_lab.sql` | آزمایشگاه CDC |
| `tests/ops/` | تست‌های واحد (بدون نیاز به دیتابیس) |
| `.github/workflows/p3-ops.yml` | CI همین بخش روی Linux (بخش ۸). پوشهٔ `.github/` مال نفر ۵ است و این فایل می‌تواند بعد از ساخته‌شدن `ci.yml` او (#3) در آن ادغام شود |

## ۲. DAG

```mermaid
flowchart LR
    gate{"Batch قبلی کامل است؟"} -- بله --> ingest
    gate -- نه --> blocked["ثبت تلاش Blocked<br/>FAILED، کد خروج ۳"]
    ingest --> validate --> transform --> reconcile
    transform -. "دو فرمان پشت‌سرهم" .-> dwh["retail.dwh load"] -.-> mart["retail.mart refresh"]
```

هر DagRun یک Batch است. شمارهٔ Batch از `data_interval_start` حساب می‌شود: روزهای گذشته از اول ژانویه تقسیم بر ۲۰، به‌علاوهٔ ۱.

| Batch | شروع منطقی (UTC) | پایان بازه (UTC) |
| --- | --- | --- |
| ۱ | `2025-01-01T00:00:00+00:00` | `2025-01-21T00:00:00+00:00` |
| ۲ | `2025-01-21T00:00:00+00:00` | `2025-02-10T00:00:00+00:00` |
| ۳ | `2025-02-10T00:00:00+00:00` | `2025-03-02T00:00:00+00:00` |

هر Task این فرمان را اجرا می‌کند (نمونهٔ `transform`):

```bash
python -m retail.ops.run_stage --stage transform --batch "$BATCH_ID" \
  --then 'python -m retail.mart refresh' -- python -m retail.dwh load --batch "$BATCH_ID"
```

مقدارهای `DATASET`، `BATCH_ID` و `RETAIL_TRIGGERED_BY` (شناسهٔ DagRun) از راه `env` قالب‌دار Task به فرمان می‌رسند. dev و standard دو DAG جدا با `DATASET` ثابت خودشان هستند و هیچ مقدار مشترکی ندارند.

### اجرای سه Batch

با فعال‌کردن DAG، زمان‌بند سه اجرا را به ترتیب می‌سازد و هیچ دخالت دستی لازم نیست:

```bash
airflow dags unpause retail_batch_pipeline_dev
airflow dags unpause retail_batch_pipeline_standard
```

معادل خط فرمان، بدون زمان‌بند:

```bash
airflow dags backfill retail_batch_pipeline_dev \
  --start-date 2025-01-01T00:00:00+00:00 --end-date 2025-02-10T00:00:00+00:00
```

کد خروج صفرِ این فرمان یعنی خطایی رخ نداده، نه اینکه هر سه Batch اجرا شده‌اند: Backfill روی DagRunهای موفق قبلی کاری نمی‌کند و در حالت‌های بخش ۶ با `Backfill cannot be created` و کد صفر برمی‌گردد. اسکریپتی که هر سه Batch را اجرا می‌کند (مثل `scripts/run_pipeline.sh` نفر ۵) نتیجه را از خود دیتابیس مجموعه بپرسد: پیش از شروع بالاترین `run_id` را نگه دارد و بعد از پایان بخواهد که آخرین تلاش هر ۱۲ مرحله `SUCCESS` و تازه‌تر از آن باشد:

```bash
before=$(DATASET=dev python -m retail.ops.report --last-run-id)
airflow dags backfill retail_batch_pipeline_dev \
  --start-date 2025-01-01T00:00:00+00:00 --end-date 2025-02-10T00:00:00+00:00
DATASET=dev python -m retail.ops.report --require-complete --since "$before"    # کد ۰ فقط اگر کامل باشد
```

بعد از اجرای زمان‌بند هم، وقتی `airflow dags list-runs` سه `success` نشان داد، `DATASET=dev python -m retail.ops.report --require-complete` همین را از دیتابیس تأیید می‌کند.

### اجرای مجدد فقط Batch دوم

اول، تا وقتی DAG هنوز فعال است، صبر کنید تا هیچ اجرایی در جریان نباشد (استثنا: اجرای Backfillی که پردازه‌اش دیگر زنده نیست؛ پایین‌تر)؛ بعد DAG را Pause کنید و یک بار دیگر بررسی کنید؛ سپس Backfill را با هر دو تاریخ برابر شروع منطقی همان Batch اجرا کنید:

```bash
airflow dags list-runs -d retail_batch_pipeline_dev --state running    # با DAG فعال، تا خالی شدن تکرار کنید
airflow dags pause retail_batch_pipeline_dev
airflow dags list-runs -d retail_batch_pipeline_dev --state running    # باید خالی باشد
airflow dags backfill retail_batch_pipeline_dev \
  --start-date 2025-01-21T00:00:00+00:00 --end-date 2025-01-21T00:00:00+00:00 \
  --reset-dagruns --yes
```

ترتیب مهم است: Pause وسط یک بارگذاری، Task بعدی و Retry را متوقف می‌کند و آن DagRun معمولاً در حالت `running` می‌ماند؛ فقط اگر Task در حال اجرا آخرین Task باشد و موفق شود، یا در آخرین تلاشش شکست بخورد، زمان‌بند ظرف چند دقیقه آن را `success` یا `failed` می‌کند. Backfillِ تاریخ دیگری پشت `max_active_runs` منتظر می‌ماند و Backfillِ همان تاریخ با `Backfill cannot be created` و کد خروج صفر برمی‌گردد (نکتهٔ اول بخش ۶). اگر بعد از Pause هنوز اجرایی `running` است، یکی از این دو کار را بکنید: DAG را دوباره فعال کنید، بگذارید آن اجرا تمام شود و از خط اول شروع کنید؛ یا آن را در UI (Browse > DAG Runs) به `failed` تغییر دهید و Backfill را از `2025-01-21T00:00:00+00:00` تا `2025-02-10T00:00:00+00:00` اجرا کنید تا Batch نیمه‌کاره هم دوباره اجرا شود (روال کامل در بخش ۶).

استثنا: اجرای `running` از نوع `backfill` را زمان‌بند هرگز ادامه نمی‌دهد، چه DAG فعال باشد چه Pause، و Backfillِ تازهٔ همان تاریخ هم آن را رد نمی‌کند، بلکه تصاحبش می‌کند و Task در حال اجرایش را متوقف می‌کند (نکتهٔ دوم بخش ۶). اگر Backfillِ خودش هنوز اجرا می‌شود، صبر کنید تا تمام شود. اگر آن پردازه دیگر زنده نیست (کانتینر دوباره راه افتاده یا پردازه کشته شده است)، صبر نکنید: آن را در UI (Browse > DAG Runs) به `failed` تغییر دهید. نوع اجرا را ستون Run Type همان صفحه نشان می‌دهد، نه شناسه‌اش: Backfill اجرای موجودِ یک تاریخ را با همان شناسه (مثلاً `scheduled__…`) به کار می‌گیرد و فقط نوعش را `backfill` می‌کند.

دلیل Pause: `--reset-dagruns` پیش از شروع Backfill وضعیت Taskهای آن DagRun را پاک می‌کند و خود DagRun را در صف (`queued`) می‌گذارد. اگر DAG فعال باشد، زمان‌بند ممکن است همان DagRun را زودتر از Backfill بردارد؛ آن‌وقت Backfill با پیام `Backfill cannot be created` و کد خروج صفر برمی‌گردد و Batch در پس‌زمینه دوباره اجرا می‌شود. اگر هم Batch دیگری در حال اجرا باشد، Backfill تا ابد منتظر `max_active_runs` می‌ماند.

اگر پوشهٔ `dags/` در پیکربندی Airflow ثبت نشده است، فقط فرمان‌های `airflow dags backfill` با افزودن `-S dags/retail_batch_pipeline.py` کار می‌کنند. اجرای زمان‌بند (`airflow dags unpause`) حتماً به ثبت پوشه در `AIRFLOW__CORE__DAGS_FOLDER` نیاز دارد.

### از «Trigger DAG» استفاده نکنید

دکمهٔ Trigger در UI، `airflow dags trigger` و `airflow dags test` اجرای دستی می‌سازند. Airflow بازهٔ دادهٔ اجرای دستی را طوری می‌گذارد که به تاریخ منطقی **ختم** شود؛ پس اجرای دستی با تاریخ `2025-01-21` در واقع بازهٔ Batch اول را می‌گیرد. DAG چنین اجرایی را رد می‌کند: Task بدون Retry و با پیام `Manual and test DagRuns are not supported` شکست می‌خورد و هیچ فرمانی اجرا نمی‌شود. اجرای دستی با تاریخی بعد از `2025-02-10` هیچ Taskی ندارد و بدون بارگذاری داده سبز می‌شود؛ این اجرا بی‌ضرر است ولی معنایی ندارد.

اجرای دستیِ ردشده‌ای که دقیقاً روی تاریخ منطقی یکی از Batchها ساخته شده باشد، آن تاریخ را **اشغال** می‌کند: زمان‌بند برای تاریخی که DagRun دارد اجرای تازه نمی‌سازد و Backfill همان DagRun دستی را با بازهٔ دادهٔ اشتباهش دوباره به کار می‌گیرد و با همان پیام رد می‌شود. `airflow dags test <dag> <تاریخ Batch>` حتی DagRun موجود و موفق همان تاریخ را حذف و جایگزین می‌کند. راه رفع: آن DagRun دستی را حذف کنید (UI: ‏Browse > DAG Runs، انتخاب ردیف و Delete) و سپس همان Batch را با `airflow dags backfill` و تاریخ شروع و پایان برابر اجرا کنید. Backfillی که روی چنین DagRunی اجرا شود نوع آن را `backfill` ثبت می‌کند، ولی شناسه (`manual__…`) و بازهٔ داده‌اش عوض نمی‌شود. موتور `airflow` آزمون‌ها (بخش ۷.۱) چنین DagRunی را از روی همین بازهٔ داده پیش از شروع تشخیص می‌دهد، چه Backfill آن را به کار گرفته باشد چه نه، و با همین راهنما متوقف می‌شود.

## ۳. تصمیم‌های طراحی و دلیل هرکدام

| تصمیم | دلیل |
| --- | --- |
| `DeltaDataIntervalTimetable` با طول ۲۰ روز، `start_date=2025-01-01` و `end_date=2025-02-10` | بازهٔ دادهٔ هر اجرا دقیقاً پنجرهٔ یک Batch می‌شود و فقط سه اجرا ساخته می‌شود. `end_date` آخرین **شروع** مجاز است، نه پایان بازه. Cron نمی‌تواند «هر ۲۰ روز از یک مبدأ» را بیان کند. |
| `catchup=True` | هر سه تاریخ در گذشته‌اند. بدون Catchup زمان‌بند از دورهٔ جاری شروع می‌کند که بعد از `end_date` است؛ پس هیچ‌کدام از سه اجرا را نمی‌سازد. |
| `max_active_runs=1` | دو Batch هرگز هم‌زمان اجرا نمی‌شوند. |
| `depends_on_past=True` برای `validate`، `transform` و `reconcile` | در اجرای زمان‌بند، هر مرحله فقط وقتی شروع می‌شود که همان مرحله در Batch قبلی موفق بوده باشد. `airflow dags backfill` این شرط را برای اولین تاریخ بازه‌اش نادیده می‌گیرد؛ آنجا ترتیب را فقط دروازهٔ `ingest` (بخش ۴) نگه می‌دارد. |
| `depends_on_past=False` فقط برای `ingest`، به‌همراه دروازهٔ ترتیب (بخش ۴) | Taskی که منتظر `depends_on_past` بماند هرگز تمام نمی‌شود و Airflow چنین DagRunی را به‌عنوان بن‌بست شکست نمی‌دهد. اگر Batch دوم شکست بخورد، DagRun سوم در حالت `running` می‌ماند و تنها جای `max_active_runs` را می‌گیرد؛ آن‌وقت Backfill بازیابی هم منتظر می‌ماند. دروازه سخت‌گیرتر از `depends_on_past` است (کل Batch قبلی باید موفق باشد) و DagRun مسدود را با شکست ثبت‌شده تمام می‌کند. |
| `retries=2` و `retry_delay=30s` | خطای گذرا (قفل، قطع کوتاه اتصال) با تلاش دوباره حل می‌شود. هر تلاش یک ردیف جدا در `ops.pipeline_run` دارد. ۳۰ ثانیه برای دادهٔ این پروژه کافی و برای نمایش کوتاه است. |
| `skip_on_exit_code=None` | پیش‌فرض BashOperator کد خروج ۹۹ را «Skipped» حساب می‌کند. در آن صورت مرحله‌های بعدی هم Skip می‌شوند و DagRun سبز می‌ماند. اینجا هر کد غیرصفر شکست است. |
| `append_env=True` | متغیرهای اتصال (`PG*`، `DATA_DIR`) از محیط سرویس Airflow به فرمان می‌رسند. بدون آن، `env` جای کل محیط را می‌گیرد. |
| `do_xcom_push=False` | آخرین خط stdout خلاصهٔ JSON است و نباید در متادیتای Airflow ذخیره شود. منبع وضعیت `ops.pipeline_run` است. |
| مقدارها در `env` قالب‌دار، نه در متن bash | متن اسکریپت ثابت می‌ماند، نقل‌قول اشتباه یا تزریق مقدار ممکن نیست و همان متن در تست واحد اجرا می‌شود. |
| `exec` در اسکریپت bash | wrapper جای bash را می‌گیرد؛ سیگنال توقف Airflow مستقیم به wrapper می‌رسد و کد خروج بدون واسطه برمی‌گردد. |
| بعد از سیگنال توقف، فرمان مرحله ۱۰ ثانیه فرصت دارد و سپس wrapper آن را `SIGKILL` می‌کند (`KILL_AFTER`) | Airflow هنگام توقف Task فقط `SIGTERM` به گروه پردازهٔ فرمان می‌فرستد؛ `SIGKILL` بعدی‌اش (بعد از `killed_task_cleanup_time`، پیش‌فرض ۶۰ ثانیه) فقط به پردازهٔ خود Task می‌رسد، چون BashOperator فرمان را در نشست جدا (`setsid`) اجرا می‌کند. فرمانی که `SIGTERM` را نادیده بگیرد بعد از شکست‌خورده حساب شدن تلاش همچنان می‌نویسد و ممکن است کنار تلاش بعدی اجرا شود. ده ثانیه برای Rollback یک تراکنش کافی است و ثبت ردیف `FAILED` را زودتر از آن ۶۰ ثانیه تمام می‌کند. |
| سقف پیام: هر خط stderr تا ۳۰۰ نویسه، کل `message` تا ۴۰۰۰ نویسه، ستون پیام گزارش تا ۷۰ نویسه | یک Stack trace یا خط خیلی بلند نباید `ops.pipeline_run` و جدول گزارش را ناخوانا کند. متن کامل در لاگ Task می‌ماند. |
| یک Task برای `transform` با `--then` | طبق قرارداد این مرحله دو فرمان پشت‌سرهم است و یک ردیف وضعیت دارد. اگر `mart refresh` شکست بخورد کل مرحله `FAILED` است و Retry هر دو فرمان را دوباره اجرا می‌کند؛ این کار امن است چون فرمان‌ها Idempotent هستند. |
| ثبت `RUNNING` در تراکنش جدا و قبل از اجرا | شکست یا Rollback فرمان هم ردیف `FAILED` خودش را دارد. |
| کد خروج، تعیین‌کنندهٔ وضعیت | خلاصهٔ JSON فقط شمارش‌ها و پیام را می‌دهد. تنها استثنا: خلاصهٔ `status=FAILED` با کد خروج صفر شکست حساب می‌شود تا مرحلهٔ بعد روی نتیجه‌ای که سازنده‌اش رد کرده اجرا نشود. |
| `duration_s` از ساعت یکنواخت (monotonic) خود wrapper | برای همهٔ مرحله‌ها یکسان اندازه‌گیری می‌شود، هر دو فرمان `transform` را در بر می‌گیرد و با تغییر ساعت سیستم خراب نمی‌شود. |
| رد اجرای دستی و آزمایشی | بازهٔ دادهٔ چنین اجرایی Batch اشتباه را نشان می‌دهد (بخش ۲). |
| تاریخ با آفست صریح `+00:00` در همهٔ فرمان‌ها | نتیجه به منطقهٔ زمانی پیش‌فرض Airflow وابسته نیست. |
| Backfill تک‌Batch با تاریخ شروع و پایان برابر و `--reset-dagruns` | فقط همان DagRun دوباره اجرا می‌شود: وضعیت Taskهایش پاک (Clear) می‌شود و هر Task دوباره سه تلاش می‌گیرد. لاگ‌های قبلی و ردیف‌های قبلی `ops.pipeline_run` می‌مانند و شمارهٔ تلاش‌ها از عدد قبلی ادامه پیدا می‌کند. |
| بازگرداندن دیتابیس در آزمون قطع با حذف و ساخت دوباره از Dump | دیتابیس دقیقاً به حالت لحظهٔ Dump برمی‌گردد: هر شیئی که فرمان‌های تیم بعد از گرفتن Dump ساخته باشند هم از بین می‌رود. این روش به فهرست ثابتی از جدول‌ها وابسته نیست. پیش از هر حذفی Dump یک بار در دیتابیس موقت `retail_<ds>_reset_rehearsal` بازگردانی و آن دیتابیس دوباره حذف می‌شود؛ بعد خود بازگردانی روی دیتابیس هنوز خالی تمرین می‌شود. مشکل ابزار، مالکیت اشیا یا نشست‌ها پیش از بارگذاری دیده می‌شود، و اگر اشیای داخل Dump قابل بازگردانی نباشند چیزی حذف نشده است. ویژگی‌های خود دیتابیس (Tablespace، `ALTER DATABASE … SET`، `ALTER ROLE … IN DATABASE … SET`، Comment و مجوزهای دیتابیس) را `pg_restore` فقط با `--create` و بعد از `DROP DATABASE` اعمال می‌کند و در دیتابیس موقت تمرین نمی‌شوند. Comment و مجوزهایی را که خود مالک، عضوی از نقش مالک یا یک Superuser داده است، مالک دوباره می‌گذارد؛ ولی مجوز دیتابیسی که نقش دیگری با `WITH GRANT OPTION` داده باشد با `SET SESSION AUTHORIZATION` بازگردانی می‌شود که فقط Superuser اجازه‌اش را دارد. Tablespace، تنظیم‌ها و چنین مجوزهایی را پیش‌بررسی آزمون جداگانه می‌سنجد و اگر نقش اتصال نتواند اعمالشان کند، آزمون پیش از هر تغییری متوقف می‌شود. |
| خطای تزریقی حالت تیمی: Constraint Trigger معوق روی `dwh.fact_sales` | خطا در لحظهٔ `COMMIT` تراکنش واقعی `transform` و بعد از نوشتن ردیف‌ها رخ می‌دهد، بدون تغییر در کد نفر ۲. قرارداد متغیر `FAIL_AT` را برای فرمان‌های واقعی تعریف نکرده است. |
| اثبات Rollback با اثرانگشت همهٔ جدول‌های `dwh` و `mart` | شمارش Factها به‌تنهایی تغییر یک بُعد یا Mart را که جدا Commit شده باشد نشان نمی‌دهد. |
| Slot موقت در آزمایشگاه CDC | با بسته‌شدن نشست حذف می‌شود، حتی اگر اسکریپت وسط کار متوقف شود. |
| دو موتور برای آزمون‌ها (`airflow` و `direct`) | موتور `airflow` رفتار واقعی `airflow dags backfill` را ثابت می‌کند (ساخت DagRun، Retry با `retry_delay`، وضعیت `failed`)؛ در این موتور DAG در حالت Pause است و اجرای خود زمان‌بند ثابت نمی‌شود. موتور `direct` همان فرمان‌ها را بدون Airflow اجرا می‌کند تا شواهد روی هر ماشینی تکرارپذیر باشد (بخش ۷.۱). |
| موتور `airflow` اول بررسی می‌کند DagRunی در حال اجرا نباشد، بعد DAG را Pause می‌کند و Pause می‌گذارد | زمان‌بندِ فعال DagRunهایی را که `--reset-dagruns` در صف می‌گذارد خودش برمی‌دارد، بدون متغیرهایی که گام آزمون تزریق می‌کند؛ آن‌وقت Backfill کاری نمی‌کند. بررسی پیش از Pause است چون DagRunِ یک DAG ‏Pause‌شده جلو نمی‌رود و بارگذاری در جریان را نیمه‌کاره نگه می‌دارد. اگر بین این دو لحظه اجرایی شروع شده باشد، موتور Pause خودش را برمی‌گرداند. بازکردن DAG با اپراتور است، چون آزمون نمی‌داند DAG باید فعال بماند یا نه. |
| Backfillهای آزمون با `AIRFLOW__SCHEDULER__SCHEDULE_AFTER_TASK_EXECUTION=False` | در Backfill دو نویسنده Task پایین‌دستی را زمان‌بندی می‌کنند: حلقهٔ Backfill و «mini scheduler» ناظر Task بالادستی. اگر هم‌زمان شوند شمارهٔ تلاش دو بار بالا می‌رود و Task یک تلاش کمتر از `retries + 1` می‌گیرد، در حالی که سناریوها دقیقاً سه تلاش را می‌شمارند. با این تنظیم فقط حلقهٔ Backfill می‌ماند. در Backfill دستی هم می‌توان همین متغیر را گذاشت؛ بدون آن بدترین حالت یک تلاش کمتر است. |
| `--step-timeout` با پیش‌فرض ۷۲۰۰ ثانیه برای هر Backfill یا هر تلاش مرحله (صفر یعنی بدون سقف) | گامی که گیر کرده (مثلاً Backfill منتظر `max_active_runs`) باید آزمون را با شواهد و پیام روشن تمام کند، نه اینکه تا ابد بماند. زمان بارگذاری `standard` با کد واقعی تیم هنوز اندازه‌گیری نشده است؛ اگر یک گام سالم بیش از دو ساعت طول می‌کشد سقف را بالا ببرید. |
| گامی که از سقف بگذرد، یا آزمونی که `SIGTERM` یا `SIGHUP` بگیرد، به ترتیب خود Airflow متوقف می‌شود | موتور `airflow` هر Backfill را در نشست جدا اجرا می‌کند و `SIGTERM` را به کل گروه پردازهٔ آن می‌فرستد. Backfill فقط DagRunی را که در حال اجرا دارد `failed` می‌کند؛ DagRunهای Batchهای بعدیِ همان گام که `--reset-dagruns` در صف گذاشته `queued` می‌مانند: Backfill بعدی همان‌ها را دوباره به کار می‌گیرد، ولی اگر یکی را زمان‌بند ساخته باشد (نوع `scheduled`)، با Unpause اجرا و در دروازهٔ `ingest` رد می‌شود. ناظر هر Task در حال اجرا هم Task را متوقف می‌کند تا `on_kill` سیگنال را به wrapper برساند و تلاش `FAILED` ثبت شود. کشتن فقط پردازهٔ Backfill، Taskها را بی‌صاحب رها می‌کرد. آزمون `killed_task_cleanup_time` به‌علاوهٔ ۳۰ ثانیه صبر می‌کند، باقی‌ماندهٔ گروه را `SIGKILL` می‌کند و DagRunهایی را که هنوز `running` مانده‌اند و DagRunهای `queued`ی را که با Unpause اجرا می‌شوند (نوعشان `backfill` نیست) نام می‌برد. موتور `direct` هم هر wrapper را در نشست جدا اجرا می‌کند، تا قطع ترمینال (`SIGHUP`) پیش از ثبت تلاش به آن نرسد؛ آن را اول با `SIGTERM` متوقف می‌کند و اگر تا ۳۰ ثانیه تمام نشود، کل نشستش را `SIGKILL` می‌کند. روی Windows این مرحلهٔ نرم وجود ندارد و wrapper با فرمانش یکجا بسته می‌شود (`taskkill /T /F`). در هر دو موتور، `SIGTERM` یا Ctrl+C دوم در این انتظار توقف را فوری می‌کند (`SIGKILL`). ولی از اولین توقف به بعد `SIGHUP` نادیده گرفته می‌شود: قطع ترمینال آن را دو بار می‌فرستد (یک بار Shell و یک بار هسته هنگام خروج Shell) و نسخهٔ دوم نباید توقف منظم را به کشتن فوری تبدیل کند. سیگنالی که فراخواننده نادیده گرفته است (مثلاً `SIGHUP` زیر `nohup`) نادیده می‌ماند. بعد از قطع ترمینال، پیام‌ها به جایی نمی‌رسند؛ کاری که برای اپراتور می‌ماند (DagRunهای نام‌برده، فرمان بازگشت دیتابیس، فرمان حذف Trigger) در `result.txt` شواهد هم ثبت می‌شود و DagRunها در فایل همان گام. در آزمون قطع، Trigger آزمون بعد از شکست یک گام فقط وقتی حذف می‌شود که دیگر هیچ نشستی به دیتابیس مجموعه وصل نباشد (حداکثر ۱۲۰ ثانیه انتظار). اگر نشستی بماند، Trigger می‌ماند تا فرمانی که هنوز اجرا می‌شود نتواند Batch دوم را Commit کند، و فرمان حذفش (`DATASET=<ds> python -m retail.ops.acceptance cleanup`) چاپ می‌شود. |
| در حالت تیمی، آزمون اجرای مجدد تلاش ناموفقِ قبل از تلاش موفق `transform` را می‌پذیرد | خطای گذرایی که Retry آن را حل کرده نقص خط لوله نیست؛ معیار آزمون برابر ماندن Snapshot است. تلاش‌ها در `transform_attempts.tsv` ثبت می‌شوند. در حالت بدلی دقیقاً یک `FAILED` و یک `SUCCESS` لازم است، چون خطا را خود آزمون تزریق می‌کند. |
| موتور `direct` فرمان‌ها را با مفسر همان پردازه (`sys.executable`) اجرا می‌کند ولی در شواهد `python` می‌نویسد | بدون Shell، پیدا کردن `python` از `PATH` قابل اعتماد نیست (روی Windows مفسر پایهٔ بدون پکیج‌های پروژه پیدا می‌شود و بعضی Linuxها فقط `python3` دارند). متن شواهد همان فرمانی است که Task اجرا می‌کند و مسیر محلی ندارد. |
| اشیای کمکی در اسکیمای `ops`: جدول‌های `ops.mock_stage_state` و `ops.mock_stage_fault` (حالت بدلی) و تابع `ops.p3_test_interrupt()` (خطای تزریقی) | طبق قرارداد منطق `ops` با نفر ۳ است (منطق اسکیماهای دیگر با هم‌تیمی‌هاست) و `retail_etl` مالک آن است. هیچ‌کدام DDL قراردادی را تغییر نمی‌دهند و موقتی‌اند: جدول‌ها با `mock_stage drop` و تابع و Trigger در پایان آزمون (یا با `DATASET=<ds> python -m retail.ops.acceptance cleanup`) حذف می‌شوند. |

## ۴. ترتیب Batchها و دروازهٔ `ingest`

قرارداد می‌گوید Batchها فقط به ترتیب ۱، ۲، ۳ پردازش می‌شوند. دو بررسی مستقل این را تضمین می‌کنند و هر دو در `ingest` انجام می‌شوند:

1. **تاریخچهٔ Airflow.** آخرین DagRun موفقی که تاریخ منطقی‌اش قبل از تاریخ منطقی این اجرا است (نه آخرین اجرای موفق از نظر زمان واقعی) باید همان Batch قبلی باشد (`prev_data_interval_start_success`). اگر نباشد، Task فرمان `run_stage --blocked` را اجرا می‌کند. به همین دلیل اجرای مجدد Batch دوم بعد از موفقیت Batch سوم مجاز است.
2. **خود دیتابیس مجموعه.** گزینهٔ `--require-previous-batch` بررسی می‌کند که آخرین تلاش هر چهار مرحلهٔ Batch قبلی در `ops.pipeline_run` برابر `SUCCESS` باشد. این بررسی لازم است چون ممکن است دیتابیس Restore یا از نو ساخته شده باشد و تاریخچهٔ Airflow هنوز اجراهای قدیمی را موفق نشان دهد.

تلاش ردشده اجرا نمی‌شود، ولی ثبت می‌شود: یک ردیف `FAILED` با پیامی که با `Blocked:` شروع می‌شود، و کد خروج ۳. پس علت توقف یک Batch همیشه در گزارش `python -m retail.ops.report` دیده می‌شود.

نتیجه در حالت زمان‌بند: اگر Batch دوم بعد از سه تلاش شکست بخورد، DagRun دوم `failed` می‌شود. زمان‌بند DagRun سوم را می‌سازد، `ingest` آن سه بار به‌عنوان Blocked ثبت و رد می‌شود و DagRun سوم هم `failed` می‌شود. هیچ اجرایی در حالت `running` نمی‌ماند.

آزمون قطع (بخش ۷.۳) همین مسیر را اجرا می‌کند: بعد از شکست Batch دوم، Batch سوم را شروع می‌کند و بررسی می‌کند که فقط سه تلاش `ingest` ثبت شده باشد، هر سه با پیام ردِ بررسی‌ای که آن موتور باید نشان دهد، و هیچ مرحلهٔ دیگری اجرا نشده باشد. در موتور `airflow` بررسی اول (تاریخچهٔ Airflow) باید رد کند: `Blocked: the previous batch has no successful DagRun in Airflow`. پیام بررسی دوم در این موتور یعنی بررسی اول کار نکرده است، و آزمون شکست می‌خورد. در موتور `direct` بررسی اول وجود ندارد و پیام بررسی دوم (دیتابیس) لازم است: `Blocked: batch 2 is not complete (…)`.

## ۵. ثبت وضعیت و مشاهده‌پذیری

### رفتار `run_stage`

```bash
python -m retail.ops.run_stage --stage validate --batch 2 -- python -m retail.ingest validate --batch 2
```

1. یک ردیف `RUNNING` در `ops.pipeline_run` درج و Commit می‌شود.
2. فرمان اجرا می‌شود؛ stdout و stderr آن بدون تغییر عبور می‌کنند.
3. آخرین خط stdout به‌عنوان JSON خوانده می‌شود و `rows_in`، `rows_valid`، `rows_rejected` و `rows_duplicate` از آن برداشته می‌شوند. مقداری که عدد صحیح نامنفی نباشد `NULL` ثبت می‌شود و در `message` یادداشت می‌شود.
4. وضعیت نهایی در تراکنش جدا ثبت می‌شود و همان کد خروج فرمان برمی‌گردد.

| وضعیت | چیزی که ثبت می‌شود |
| --- | --- |
| فرمان موفق | `SUCCESS`، شمارش‌ها، `duration_s`، و فیلد `message` خلاصه اگر وجود داشته باشد |
| فرمان ناموفق | `FAILED`؛ `message` شامل پیام خلاصه (اگر باشد)، `Command exited with code N` و در نبود پیام، پنج خط آخر stderr (هر خط حداکثر ۳۰۰ نویسه) |
| خروجی بدون JSON معتبر | شمارش‌ها `NULL`؛ `message` شامل `Missing or invalid JSON summary on the last stdout line`. وضعیت را همچنان کد خروج تعیین می‌کند. |
| `SIGTERM` یا `SIGINT` (توقف Task از Airflow) | فرمان فرزند متوقف می‌شود، ردیف `FAILED` با `Interrupted by signal N` ثبت می‌شود و کد خروج `128+N` برمی‌گردد |
| `SIGKILL` یا خاموشی ماشین | wrapper فرصت ثبت ندارد و ردیف `RUNNING` می‌ماند. تلاش بعدی همان Batch و مرحله آن را `FAILED` می‌کند و در `message` می‌نویسد که وضعیت نهایی ثبت نشده بود. `finished_at` چنین ردیفی `NULL` می‌ماند چون زمان پایانش معلوم نیست. |
| قطع اتصال هنگام ثبت نهایی | ثبت نهایی در مجموع سه بار با فاصلهٔ ۲ ثانیه امتحان می‌شود. اگر هر سه ناموفق باشد wrapper با خطا (کد خروج غیرصفر) تمام می‌شود، ردیف `RUNNING` می‌ماند و تلاش بعدی آن را مثل ردیف بالا می‌بندد. |
| دروازهٔ ترتیب | `FAILED` با `Blocked: …` و کد خروج ۳ (بخش ۴) |

`triggered_by` در Airflow شناسهٔ DagRun است، در موتور `direct` مقدار `direct__<تاریخ Batch>`، و وقتی wrapper مستقیم از خط فرمان و بدون `RETAIL_TRIGGERED_BY` اجرا شود `manual`. (این با «اجرای دستی» DagRun در بخش ۲ فرق دارد؛ آن اجرا رد می‌شود و ردیفی ثبت نمی‌کند.) برای `transform` شمارش‌ها متعلق به `retail.dwh load` هستند و مدت هر دو فرمان را در بر می‌گیرد.

### ویوها و گزارش

بعد از اجرای `sql/00_common.sql` و ساخته‌شدن نقش `retail_ro`، ویوها را برای هر مجموعه با نقش `retail_etl` نصب کنید:

```bash
DATASET=dev python -m retail.ops.views
DATASET=standard python -m retail.ops.views
```

- `ops.v_last_success(batch_id, stage, last_success_at)`: آخرین `finished_at` موفق برای هر Batch و مرحله. ستون‌ها همان ستون‌های جای‌نگهدار این ویو در `sql/00_common.sql` هستند، چون `CREATE OR REPLACE VIEW` نام ستون را عوض نمی‌کند و نصب ویو روی دیتابیسی که با آن فایل ساخته شده خطا می‌داد. (بستهٔ تحویلی پیش از ریپو این ستون را `last_success` نامیده بود.)
- `ops.v_pipeline_status`: آخرین تلاش هر Batch و مرحله با وضعیت، مدت، شمارش‌ها، پیام و `triggered_by`.
- `python -m retail.ops.report`: جدول متنی Batch × مرحله. مرحلهٔ بدون تلاش `PENDING` است. برای `RUNNING` ثانیه‌های گذشته از شروع با علامت `>` نشان داده می‌شود.

```bash
DATASET=dev python -m retail.ops.report
DATASET=dev python -m retail.ops.report --require-complete                # بعد از جدول، خط COMPLETE یا INCOMPLETE
DATASET=dev python -m retail.ops.report --require-complete --since 120    # ... و هر تلاش بعد از run_id 120
DATASET=dev python -m retail.ops.report --last-run-id                     # فقط بالاترین run_id (صفر اگر خالی است)
```

| کد خروج | معنا |
| --- | --- |
| `0` | جدول چاپ شد؛ با `--require-complete` یعنی آخرین تلاش همهٔ مرحله‌های همهٔ Batchهای `ops.batch` (و با `--since` تازه‌تر از آن `run_id`) `SUCCESS` است و خط آخر با `COMPLETE:` شروع می‌شود |
| `1` | فقط با `--require-complete`: خط آخر `INCOMPLETE: …` هر مرحلهٔ ناتمام را با وضعیتش نام می‌برد (مثلاً `batch 2 transform=FAILED; batch 3 ingest=PENDING`) |
| `2` | وضعیت خواندنی نیست؛ یک خط روی stderr علت و راه رفع را می‌گوید: اتصال برقرار نیست، جدول‌های `ops.batch` و `ops.pipeline_run` نیستند (اول `sql/00_common.sql`)، یا ویوها نصب نشده‌اند (فرمان `retail.ops.views` همان مجموعه). `--last-run-id` فقط آن دو جدول را لازم دارد. |

### مقدار `last_success` برای `/health`

```sql
SELECT max(last_success_at) FROM ops.v_last_success WHERE stage = 'reconcile';
```

کلید JSON پاسخ `/health` طبق بخش ۸.۳ قرارداد همان `last_success` می‌ماند. `reconcile` آخرین مرحله است؛ پس این مقدار زمان آخرین Batchی است که کامل تمام شده. بدون این شرط، موفقیت `ingest` یک Batch ناتمام هم «آخرین موفقیت» حساب می‌شود. اگر هنوز هیچ Batchی کامل نشده، نتیجه `NULL` است. نقش `retail_ro` روی این ویو دسترسی خواندن دارد.

## ۶. بازیابی بعد از شکست یک Batch

1. تا وقتی DAG هنوز فعال است صبر کنید تا هیچ اجرایی در جریان نباشد. بعد از شکست یک Batch، DagRun بعدی حدود یک دقیقه در حالت `running` می‌ماند (سه تلاش Blocked با فاصلهٔ ۳۰ ثانیه):

   ```bash
   airflow dags list-runs -d retail_batch_pipeline_dev --state running    # تا خالی شدن تکرار کنید
   ```

   اجرای `running` از نوع `backfill` را زمان‌بند هرگز تمام نمی‌کند. اگر Backfillِ خودش هنوز اجرا می‌شود، صبر کنید؛ اگر آن پردازه دیگر زنده نیست، صبر نکنید و آن را در UI (Browse > DAG Runs) به `failed` تغییر دهید (بخش ۲). Backfill گام ۵ چنین اجرایی را رد نمی‌کند، بلکه تصاحبش می‌کند (نکتهٔ دوم همین بخش).

2. DAG را Pause کنید تا زمان‌بند هم‌زمان با بازیابی کاری شروع نکند، و فهرست را یک بار دیگر ببینید:

   ```bash
   airflow dags pause retail_batch_pipeline_dev
   airflow dags list-runs -d retail_batch_pipeline_dev --state running
   ```

   اگر بعد از Pause هنوز اجرایی `running` است، معمولاً منتظر ماندن فایده ندارد: Task بعدی یا Retryِ یک DAG ‏Pause‌شده زمان‌بندی نمی‌شود؛ فقط اگر Task در حال اجرا آخرین Task است و موفق می‌شود، یا آخرین تلاشش شکست می‌خورد، زمان‌بند ظرف چند دقیقه DagRun را تمام می‌کند. آن را در UI (Browse > DAG Runs) به `failed` تغییر دهید.

3. ببینید چه چیزی و چرا شکست خورده است:

   ```bash
   DATASET=dev python -m retail.ops.report
   airflow dags list-runs -d retail_batch_pipeline_dev
   ```

4. علت را رفع کنید.
5. از همان Batch ناموفق تا آخرین Batch دوباره اجرا کنید (نمونه برای شکست Batch دوم):

   ```bash
   airflow dags backfill retail_batch_pipeline_dev \
     --start-date 2025-01-21T00:00:00+00:00 --end-date 2025-02-10T00:00:00+00:00 \
     --reset-dagruns --yes
   ```

6. در صورت نیاز DAG را دوباره فعال کنید: `airflow dags unpause retail_batch_pipeline_dev`. بعد از Batch سوم چیز دیگری زمان‌بندی نمی‌شود.

نکته‌ها:

- اگر DagRunی در بازهٔ Backfill در حالت `running` باشد و نوعش `backfill` نباشد، خود Backfill شروع نمی‌شود و با پیام `Backfill cannot be created` و کد خروج صفر برمی‌گردد. ولی `--reset-dagruns` پیش از آن اجرا شده است: Taskهای همهٔ DagRunهای بازه پاک شده‌اند، DagRunهای تمام‌شده به حالت `queued` رفته‌اند و Task در حال اجرا متوقف و برای اجرای دوباره علامت‌گذاری شده است. DAG را Pause نگه دارید تا زمان‌بند آن‌ها را برندارد، اجرای `running` را به `failed` تغییر دهید و گام ۵ را تکرار کنید.
- اجرای `running` از نوع `backfill` را Backfill تازه رد نمی‌کند: Taskهایش را پاک می‌کند و همان DagRun را به کار می‌گیرد. اگر Backfillِ خودش دیگر زنده نیست، Taskهای قبلی دوباره اجرا می‌شوند ولی Taskی که هنگام قطع در حال اجرا بود دیگر شروع نمی‌شود؛ Backfill با `BackfillJob is deadlocked` و کد خروج ۱ تمام می‌شود و DagRun همچنان `running` می‌ماند. اگر Backfillِ خودش هنوز زنده است، Backfill تازه Task در حال اجرای آن را متوقف می‌کند و هم‌زمان با آن همان DagRun را پیش می‌برد. پس پیش از گام ۵ صبر کنید تا Backfillِ زنده تمام شود؛ وگرنه آن DagRun را به `failed` تغییر دهید و بعد گام ۵ را اجرا کنید.
- اگر یکی از DagRunهای بازه «اجرای دستی» باشد (بخش ۲)، Backfill همان را به کار می‌گیرد و Taskهایش باز با پیام `Manual and test DagRuns are not supported` رد می‌شوند؛ آن DagRun را حذف کنید و گام ۵ را تکرار کنید.
- اجرایی که با Backfill ساخته یا دوباره اجرا شده از نوع `backfill` است و زمان‌بند آن را پیگیری نمی‌کند. برای اجرای دوبارهٔ چنین اجرایی باز از `airflow dags backfill --reset-dagruns` استفاده کنید؛ دکمهٔ Clear آن را در صف نگه می‌دارد.
- برای اجراهایی که خود زمان‌بند ساخته است، به‌جای گام‌های ۲ و ۵ می‌توان با DAG فعال، Task ناموفقِ **هر** DagRun ناموفق را Clear کرد: Task شکست‌خوردهٔ همان Batch و `ingest` مسدودشدهٔ Batchهای بعدی، هر دو با Downstream. در UI این دو کار جداست؛ فرمان زیر همه را یکجا پاک می‌کند:

  ```bash
  airflow tasks clear retail_batch_pipeline_dev \
    -s 2025-01-21T00:00:00+00:00 -e 2025-02-10T00:00:00+00:00 --only-failed --yes
  ```

## ۷. آزمون‌های پذیرش

### ۷.۱ دو موتور اجرا

| موتور | چه می‌کند | چه چیزی را ثابت می‌کند |
| --- | --- | --- |
| `--engine airflow` (پیش‌فرض) | هر گام یک `airflow dags backfill` روی DAG ‏Pause‌شده است. اگر DagRunی در حال اجرا باشد یا یک اجرای دستی (حتی اگر Backfillی آن را دوباره به کار گرفته باشد) تاریخ یکی از Batchها را اشغال کرده باشد شروع نمی‌کند؛ وگرنه DAG را Pause می‌کند و Pause می‌گذارد. کد خروج، وضعیت DagRun و لاگ هر تلاش را بررسی و ذخیره می‌کند. | رفتار واقعی Backfill در Airflow: ساخت DagRun، Retry با `retry_delay`، وضعیت `failed` و رد شدن Batch مسدود با بررسی تاریخچهٔ Airflow. اجرای خود زمان‌بند را ثابت **نمی‌کند**. به Airflow 2.10 روی Linux و دیتابیس متادیتا نیاز دارد. |
| `--engine direct` | همان فرمان‌های wrapper را با همان آرگومان‌ها، همان ترتیب، همان بررسی دیتابیسیِ دروازه (`--require-previous-batch`) و همان تعداد تلاش (یک اجرا و دو تکرار) خودش اجرا می‌کند. | wrapper، بررسی دیتابیسی دروازه، فرمان‌های مرحله و مقایسهٔ Snapshot. بررسی تاریخچهٔ Airflow در این موتور وجود ندارد. زمان‌بند، DagRun و فاصلهٔ ۳۰ ثانیه‌ای Retry را ثابت **نمی‌کند**. |

تست واحد `tests/ops/test_dag.py` متن bash هر Task را اجرا می‌کند و آرگومان‌هایش را با فرمان‌های موتور `direct` مقایسه می‌کند تا این دو از هم فاصله نگیرند.

### ۷.۲ ترتیب اجرا و پیش‌نیازها

فرمان‌ها را از ریشهٔ ریپو و در محیطی اجرا کنید که `psql`، `pg_dump` و `pg_restore` نسخهٔ ۱۶ و متغیرهای اتصال را دارد. برای موتور `airflow` این محیط کانتینر Airflow است.

گزینه‌های سه سناریوی پذیرش (دو اسکریپت `test_*.sh` و `python -m retail.ops.acceptance rca`) بعد از نام می‌آیند: `--engine airflow|direct`، `--mock`، `--evidence <پوشه>` و `--step-timeout <ثانیه>` (پیش‌فرض ۷۲۰۰؛ صفر یعنی بدون سقف). `scripts/backup_restore.sh` فقط `--mock`، `--evidence <پوشه>` و `--replace-existing` را می‌پذیرد و `cdc_lab/run_lab.sh` فقط یک آرگومان موضعی دارد: پوشهٔ شواهد.

برای هر مجموعه (`DATASET=dev` و سپس `DATASET=standard`) به این ترتیب:

| گام | فرمان | پیش‌نیاز | وضعیت پایانی |
| --- | --- | --- | --- |
| ۰ | `python -m pytest tests/ops` | Airflow 2.10 برای تست‌های DAG و موتور `airflow`، و `bash` برای تست متن Taskها؛ در نبودشان همان تست‌ها Skip می‌شوند | — |
| ۱ | `DATASET=dev bash scripts/test_interrupt_backfill.sh` | دیتابیس `retail_dev` تازه مقداردهی‌شده و **خالی** (جدول‌ها ساخته، بدون داده و بدون ردیف در `ops.pipeline_run`)؛ نقش اتصال مالک دیتابیس و **همهٔ اسکیماها و اشیای آن** و دارای `CREATEDB` (بخش ۱۲)؛ هیچ نشست دیگری به آن وصل نباشد (سرویس API متوقف) | هر سه Batch بارگذاری شده |
| ۲ | `DATASET=dev bash scripts/test_rerun_batch2.sh` | هر سه Batch موفق | بدون تغییر |
| ۳ | `DATASET=dev python -m retail.ops.acceptance rca` | — (اگر Batch اول بارگذاری نشده باشد خودش آن را اجرا می‌کند) | Batch دوم دوباره سالم |
| ۴ | `bash scripts/backup_restore.sh` | فقط `retail_dev`؛ داده بارگذاری شده؛ `CREATEDB`؛ نقش اتصال مالک همهٔ اشیای `retail_dev` (بخش ۱۲)؛ هیچ Batchی در حال بارگذاری نباشد (DAG در حالت Pause) | بدون تغییر؛ `retail_restore` حذف شده |
| ۵ | `bash cdc_lab/run_lab.sh docs/evidence/cdc/dev` | `retail_lab`، `wal_level=logical`، نقش دارای `REPLICATION`؛ هیچ تراکنش بلندی در خوشه باز نباشد | Slot حذف شده |

آزمون قطع اول می‌آید چون از دیتابیس خالی شروع می‌کند و در پایان هر سه Batch را بارگذاری‌شده تحویل می‌دهد؛ آزمون اجرای مجدد دقیقاً همین وضعیت را لازم دارد.

### ۷.۳ هر سناریو چه می‌کند

**اجرای مجدد Batch دوم (آزمون پذیرش ۳).** Snapshot شاخص‌ها را ذخیره می‌کند، فقط Batch دوم را دوباره اجرا می‌کند، دوباره Snapshot می‌گیرد و هر دو را مقایسه می‌کند. همچنین بررسی می‌کند که بعد از شروع آزمون فقط Batch دوم ردیف جدید در `ops.pipeline_run` داشته باشد و آخرین تلاش `transform` موفق باشد. در حالت تیمی تلاش ناموفقی که Retry آن را حل کرده پذیرفته و در `transform_attempts.tsv` ثبت می‌شود.

**قطع ETL و بازیابی (آزمون پذیرش ۶).**

1. از دیتابیس خالی Dump می‌گیرد و آن را اول در دیتابیس موقت `retail_<ds>_reset_rehearsal` بازگردانی می‌کند. اگر نشود (مثلاً شیئی مال نقش دیگری است)، پیش از هر حذفی با علت متوقف می‌شود. بعد خود بازگردانی را یک بار روی دیتابیس هنوز خالی تمرین می‌کند.
2. سه Batch را سالم اجرا می‌کند و Snapshot «اجرای سالم» را نگه می‌دارد.
3. دیتابیس را به حالت خالی برمی‌گرداند و Batch اول را اجرا می‌کند.
4. `transform` Batch دوم را داخل تراکنش خودش شکست می‌دهد (در حالت تیمی با Trigger معوق، در حالت بدلی با `FAIL_AT=transform`). هر سه تلاش باید `FAILED` ثبت شوند و علت تزریقی باید در پیام یا لاگ **هر سه** دیده شود. خطای تزریقی در پایان همین گام برداشته می‌شود؛ اگر گام قطع شده باشد، فقط وقتی که هیچ نشست دیگری به دیتابیس وصل نیست (بخش ۳).
5. ثابت می‌کند چیزی از `transform` ناموفق در دیتابیس نمانده است: صفر ردیف Batch دوم در Factها، اثرانگشت یکسان همهٔ جدول‌های `dwh` و `mart` قبل و بعد از شکست (حالت تیمی)، و Snapshot یکسان.
6. تا وقتی Batch دوم ناتمام است Batch سوم را شروع می‌کند و انتظار دارد رد شود: دقیقاً سه تلاش `ingest` با وضعیت `FAILED` و پیام ردِ بررسی‌ای که همان موتور باید نشان دهد، و هیچ ردیف دیگری در `ops.pipeline_run` (بخش ۴).
7. Batch دوم را که دیگر خطایی ندارد و سپس Batch سوم را اجرا می‌کند و Snapshot نهایی را با Snapshot اجرای سالم مقایسه می‌کند.

اگر آزمون متوقف شود و دیتابیس همان دیتابیس شروع باشد (همان OID؛ یعنی پیش از اولین بازگردانی، یا بازگردانی پیش از `DROP DATABASE` شکست خورده است، مثلاً چون به دیتابیس نگه‌داری وصل نشده یا نشستی تازه وصل شده بود)، پیام `retail_<ds> was not changed.` می‌گوید دیتابیس دست نخورده است و Dump پاک می‌شود. اگر دیتابیس دوباره ساخته شده باشد یا نتوان بررسی‌اش کرد، Dump دیتابیس خالی نگه داشته می‌شود و مسیرش همراه فرمان بازگشت چاپ می‌شود: `dropdb --if-exists --maintenance-db=postgres retail_<ds> && pg_restore --create -d postgres <مسیر Dump>` (به‌جای `postgres` مقدار `RETAIL_MAINTENANCE_DB`، اگر تنظیم شده باشد). این فرمان را وقتی اجرا کنید که هیچ نشست دیگری به دیتابیس وصل نیست؛ وگرنه `dropdb` (بدون `--force`) با خطا متوقف می‌شود و چیزی تغییر نمی‌کند. `dropdb` به همان دیتابیس نگه‌داری `pg_restore` وصل می‌شود؛ پس اگر `pg_restore` نتواند به آن وصل شود، `dropdb` زودتر شکست می‌خورد و دیتابیسی حذف نمی‌شود. همهٔ این‌ها (`database_changed`، `initial_dump`، `return_to_initial_state` و وضعیت Trigger آزمون در `test_trigger`) در `result.txt` شواهد هم ثبت می‌شوند، تا بعد از قطع ترمینال یا کشته شدن پردازه هم پیدا شوند؛ مسیر Dump از لحظهٔ گرفتنش آنجاست. اگر Trigger آزمون مانده باشد (پردازه کشته شده، یا نشستی هنوز وصل بوده و پیامش چاپ شده)، بعد از رفتن آن نشست‌ها با `DATASET=<dev|standard> python -m retail.ops.acceptance cleanup` حذفش کنید؛ بدون `DATASET` این فرمان سراغ `retail_dev` می‌رود. اگر دیتابیس موقت `retail_<ds>_reset_rehearsal` از اجرای کشته‌شده‌ای مانده باشد، آزمون پیش از هر تغییری متوقف می‌شود و فرمان حذفش را چاپ می‌کند.

**RCA.** یک بایت از **کپی** `pos_batch_02.csv.gz` را در پوشهٔ موقت عوض می‌کند، Batch دوم را با `DATA_DIR` همان پوشه اجرا می‌کند و انتظار دارد هر سه تلاش `ingest` با علت «مغایرت SHA-256» شکست بخورند. `DATA_ROOT` را هم روی همان پوشه می‌گذارد، چون اسکلت فعلی `retail.common` آن را به‌جای `DATA_DIR` می‌خواند (بخش ۱۳). بعد فایل سالم را برمی‌گرداند، هش آن را با Manifest می‌سنجد و Batch دوم را از پوشهٔ دادهٔ اصلی دوباره اجرا می‌کند. فایل‌های اصلی هرگز تغییر نمی‌کنند. گزارش کامل: [RCA.md](evidence/rca/RCA.md).

### ۷.۴ حالت بدلی (`--mock`)

برای تمرین قبل از آماده‌شدن فرمان‌های نفرهای ۱، ۲ و ۴ است و **هیچ دادهٔ واقعی بارگذاری نمی‌کند**:

- `ingest` بدلی SHA-256 سه فایل Batch را واقعاً با Manifest مقایسه می‌کند. شمارش‌ها بدون خواندن فایل‌ها از `stats` در Manifest برداشته می‌شوند و شاخص‌ها مصنوعی‌اند (`batch × rows`). برابر بودن این عددها چیزی دربارهٔ دادهٔ واقعی نمی‌گوید.
- وضعیت در `ops.mock_stage_state` نگه داشته می‌شود. هر مرحله نتیجهٔ Commit‌شدهٔ مرحلهٔ قبلی را لازم دارد.
- هر تلاشی که فرمان بدلی را اجرا کرده علامت دارد: پیام آن در `ops.pipeline_run` با `MOCK stage double:` شروع می‌شود (تلاش موفق: `MOCK stage double: no team code ran`؛ تلاش ناموفق: همین پیشوند و سپس علت شکست)، گزارش یک خط `WARNING` با تعداد این تلاش‌ها دارد، و لاگ Task یک خط هشدار. تلاش Blocked این پیشوند را ندارد، چون wrapper آن را ثبت می‌کند و فرمان بدلی اصلاً اجرا نمی‌شود.
- اگر جدول‌های واقعی (`raw.pos_sales`، `raw.online_sales`، `raw.returns`، `dwh.fact_sales`) داده داشته باشند، فرمان بدلی اجرا نمی‌شود.

```bash
DATASET=dev python -m retail.ops.mock_stage init          # ساخت دو جدول بدلی
DATASET=dev bash scripts/test_interrupt_backfill.sh --engine direct --mock
DATASET=dev bash scripts/test_rerun_batch2.sh --engine direct --mock
DATASET=dev python -m retail.ops.acceptance rca --engine direct --mock
bash scripts/backup_restore.sh --mock
DATASET=dev python -m retail.ops.mock_stage reset --yes   # خالی‌کردن تاریخچه و وضعیت بدلی برای اجرای دوباره
DATASET=dev python -m retail.ops.mock_stage drop          # حذف جدول‌های بدلی
```

در حالت بدلی، آزمون اجرای مجدد یک خطای گذرا هم نشان می‌دهد: اولین تلاش `transform` داخل تراکنش شکست می‌خورد و تلاش بعدی موفق می‌شود (`transform_attempts.tsv`).

برای تمرین توقف واقعی، `RETAIL_OPS_MOCK_TX_DELAY=<ثانیه>` تراکنش مرحلهٔ بدلی را بعد از نوشتن و پیش از Commit باز نگه می‌دارد، تا سیگنالی که در این فاصله برسد نوشته‌ای برای Rollback داشته باشد. CI با همین متغیر به `transform` در حال اجرای Batch دوم `SIGTERM` واقعی می‌فرستد (بخش ۸).

متغیر `RETAIL_OPS_MOCK=1` فقط از راه `--mock` یا برای تمرین دستی تنظیم می‌شود و **هرگز** نباید در محیط دائمی سرویس‌های Airflow باشد. ردیف‌های بدلی از `ops.v_last_success` حذف نمی‌شوند؛ پس دیتابیسی که با فرمان بدلی پر شده برای `/health` قابل اعتماد نیست.

### ۷.۵ شواهد

پوشهٔ پیش‌فرض هر اجرا `docs/evidence/<موضوع>/<موتور>-<حالت>/<dataset>/` است؛ برای نمونه `docs/evidence/backfill/airflow-team/standard/`. موضوع برای اجرای مجدد `rerun`، برای قطع و بازیابی `backfill` و برای RCA همان `rca` است.

| فایل | محتوا |
| --- | --- |
| `result.txt` | اولین خط `result=PASSED` یا `result=FAILED` (یا `result=RUNNING` اگر اجرا هنوز تمام نشده یا پردازه‌اش کشته شده باشد)؛ سپس سناریو، موتور، حالت، مجموعه، نسخه‌ها، زمان‌ها و نتیجهٔ هر مقایسه (تعداد خط و SHA-256 دو فایل برابر) یا متن خطا. اگر اجرا ناتمام بماند، کاری که برای اپراتور مانده هم اینجاست: `database_changed`، `initial_dump` و `return_to_initial_state` (بخش ۷.۳)، `test_trigger` و `left_in_airflow` (DagRunهایی که باید `failed` شوند) |
| `<گام>.txt` | در موتور `airflow` خروجی کامل Backfill با خط فرمان و کد خروج؛ در موتور `direct` خط فرمان، خروجی و کد خروج هر تلاش. گام‌ها: `healthy_batches1_to_3`، `interrupted_batch1`، `failed_batch2`، `blocked_batch3`، `recovered_batch2`، `recovered_batch3` (قطع)؛ `rerun_batch2` (اجرای مجدد)؛ `damaged_batch2`، `repaired_batch2` و در صورت نیاز `prerequisite_batch1` (RCA) |
| `<گام>.batchN.state.txt` | شناسه و وضعیت اجرای آن Batch. در موتور `direct` وضعیت `success`، `failed`، `interrupted` (گام نیمه‌کاره قطع شده) یا `not started` است. |
| `<گام>.run_id=….attempt=N.txt` | فقط موتور `airflow`: آنچه همان گام در لاگ Task آن تلاش نوشته است. Airflow لاگ تلاشی با همان شناسهٔ اجرا و همان شمارهٔ تلاش را به انتهای فایل قبلی اضافه می‌کند (مثلاً بعد از حذف DagRun یا ساخت دوبارهٔ دیتابیس متادیتا)؛ آزمون اندازهٔ هر فایل را پیش از گام نگه می‌دارد و فقط ادامهٔ آن را می‌خواند، تا متن اجرای قدیمی علت شکست این گام حساب نشود. |
| `*_attempts.tsv` | تلاش‌های ثبت‌شده در `ops.pipeline_run` با وضعیت و پیام: `failed_transform_attempts`، `blocked_ingest_attempts` (قطع)، `transform_attempts` (اجرای مجدد)، `failed_ingest_attempts` (RCA) |
| `*_pipeline_status.txt` | خروجی `retail.ops.report` در همان لحظه |
| `healthy_kpis.txt`، `recovered_kpis.txt`، `before_failure.txt`، `after_failure.txt`، `before_batch2.txt`، `after_batch2.txt` | Snapshot شاخص‌ها |
| `rollback.diff`، `recovery.diff`، `batch2.diff` | نتیجهٔ مقایسهٔ دو Snapshot. فایل خالی یعنی برابرند؛ اثبات اینکه مقایسه واقعاً انجام شده در `result.txt` است. |
| `rollback.txt` | تعداد ردیف‌های Commit‌شدهٔ `transform` ناموفق (باید صفر باشد) و در حالت تیمی نتیجهٔ مقایسهٔ اثرانگشت جدول‌ها (`IDENTICAL: …` یا `DIVERGED: …`) |
| `before_failure_tables.txt`، `after_failure_tables.txt`، `rollback_tables.diff` | فقط حالت تیمی: اثرانگشت (تعداد ردیف و Checksum) هر جدول `dwh` و `mart` قبل و بعد از شکست، و مقایسهٔ آن‌ها |
| `hashes.txt` | فقط RCA: نام فایل، هش Manifest، هش فایل خراب و هش فایل ترمیم‌شده |

هر اجرا پوشهٔ خودش را ابتدا خالی می‌کند، ولی فقط اگر `result.txt` در آن باشد؛ پوشه‌ای با فایل‌های دیگر دست نمی‌خورد و آزمون شروع نمی‌شود. همهٔ فایل‌ها UTF-8 با پایان خط LF هستند و نام‌هایشان روی Windows هم معتبر است.

### ۷.۶ Snapshot شاخص‌ها

در حالت تیمی، Snapshot خروجی `scripts/snapshot_kpis.sql` (نفر ۴) است که با `psql` در یک تراکنش `REPEATABLE READ READ ONLY` و منطقهٔ زمانی UTC اجرا می‌شود. شرط‌های این فایل در بخش ۱۲ آمده است. اگر دو Snapshot فقط در ترتیب ردیف‌ها فرق داشته باشند، پیام خطا همین را می‌گوید تا با مغایرت واقعی داده اشتباه نشود.

تراکنش Snapshot با `lock_timeout = 60s` اجرا می‌شود. دلیل: جدولی که هم‌زمان بازسازی می‌شود (`TRUNCATE`، `DROP` یا `REFRESH MATERIALIZED VIEW`) قفل انحصاری دارد و خواندن آن بدون سقف زمانی تا پایان آن تراکنش منتظر می‌ماند. با این سقف، Snapshot بعد از یک دقیقه با خطای روشن `lock timeout` تمام می‌شود و آزمون ناموفق ثبت می‌شود.

## ۸. وضعیت اجراها

### آنچه اجرا و بررسی شده است

اجراهای زیر در تاریخ ۲۰۲۶‑۱۲‑۰۷ (UTC) روی یک ماشین Windows با PostgreSQL 16.11، Python 3.11.9 و Airflow 2.10.5 انجام شده‌اند. این ماشین Docker و WSL ندارد. شواهد Commit‌شده با کد همین شاخه دوباره تولید شده‌اند: روی یک خوشهٔ موقت PostgreSQL 16.11 با `wal_level=logical`، نقش‌ها و مجوزهای `01_init.sh` (به‌علاوهٔ `REPLICATION`) و اسکیمای `sql/00_common.sql` همین ریپو، و دادهٔ اصلی درس. شمارش‌ها، Snapshotها، هش‌ها و شماره‌های `run_id` همان شواهد بستهٔ پیش از ریپو ماندند؛ فقط زمان‌ها، شناسهٔ تصادفی خطای تزریقی آزمون اجرای مجدد، نام Slot موقت CDC، اندازهٔ Dump (اسکیمای دیتابیس اکنون از `00_common.sql` ریپو است) و خلاصهٔ JSON فرمان بدلی عوض شدند: این خلاصه دیگر کلید `dataset` ندارد، چون `emit_summary` اسکلت `retail.common` آن را نمی‌نویسد (بخش ۱۲، نفر ۵). اجرای همین‌ها روی Linux در بخش CI پایین آمده است.

| مورد | نتیجه | شواهد |
| --- | --- | --- |
| تست‌های واحد `tests/ops` | ۲۱۲ تست موفق با `retail.common` همین ریپو، شامل بارگذاری هر دو DAG در Airflow 2.10.5 و اجرای متن bash هر Task. بستهٔ تحویلی پیش از ریپو ۱۸۱ تست داشت و با psycopg 3.3.9 و 3.1.20 موفق بود؛ بدون Airflow، ۱۵۱ موفق و ۵ Skip | — |
| Dry run خود Airflow | `airflow dags backfill --dry-run` برای هر دو DAG روی بازهٔ کامل: سه اجرا، هر کدام چهار Task، بدون خطا | [airflow_dry_run.txt](evidence/rerun/airflow_dry_run.txt) |
| قطع و بازیابی، موتور `direct`، حالت بدلی | سه تلاش `FAILED`، صفر ردیف Commit‌شده، سه تلاش Blocked برای Batch سوم، Snapshot بعد از بازیابی برابر اجرای سالم | [dev](evidence/backfill/direct-mock/dev/result.txt) · [standard](evidence/backfill/direct-mock/standard/result.txt) |
| اجرای مجدد Batch دوم، موتور `direct`، حالت بدلی | Snapshot قبل و بعد برابر؛ یک تلاش ناموفق گذرا و سپس موفق | [dev](evidence/rerun/direct-mock/dev/result.txt) · [standard](evidence/rerun/direct-mock/standard/result.txt) |
| RCA، موتور `direct`، حالت بدلی | سه تلاش `ingest` با مغایرت SHA-256 ناموفق؛ بعد از ترمیم موفق | [dev](evidence/rca/direct-mock/dev/result.txt) · [standard](evidence/rca/direct-mock/standard/result.txt) |
| Backup/Restore، حالت بدلی | شمارش جدول‌ها و Snapshot مبدأ و نسخهٔ بازیابی‌شده برابر | [summary.txt](evidence/backup/mock/summary.txt) |
| آزمایشگاه CDC | سه رخداد با LSN، مقدار قبل و بعد در `UPDATE`، حذف Slot | [summary.txt](evidence/cdc/summary.txt) · [خروجی خام](evidence/cdc/logical_decoding.log) |

علاوه بر این‌ها، چهار بررسی دیگر روی همان ماشین انجام شد که شواهدشان عمداً در ریپو نیست، چون خروجی کد تیم نیستند یا کد تیمشان هنوز ادغام نشده است:

- **اتصال به کد نفر ۲**، از شاخهٔ او در Commit `428058e` (هنوز ادغام‌نشده)، با موتور `direct` و فرمان‌های جایگزینِ موقت به‌جای کد نفرهای ۱ و ۴ و فایل KPI: خط فرمان `retail.dwh init` و `retail.dwh load --batch N`، خلاصهٔ JSON در آخرین خط stdout، کدهای خروج، یک تراکنش برای کل `dwh load` (خطای تزریقی لحظهٔ `COMMIT` همه‌چیز را Rollback کرد و اثرانگشت جدول‌های `dwh` و `mart` یکسان ماند)، اجرای مجدد Idempotent Batch دوم، و ماندن Extension ‏`btree_gist` بعد از Dump و Restore آزمون قطع. آزمون قطع حالت تیمی روی dev در ۳۷ ثانیه و روی standard در ۴۷۱ ثانیه، و اجرای مجدد Batch دوم روی هر دو، موفق بودند.

- شاخه‌های **حالت تیمی** هر سه سناریو (با موتور `direct`) و Backup/Restore، با فرمان‌های جایگزینِ موقت به‌جای کد تیم: نصب و حذف Trigger خطا، اثبات Rollback با اثرانگشت جدول‌ها، رد شدن Batch سوم، اجرای فایل KPI دارای BOM و بدون نقطه‌ویرگول پایانی، و بازگرداندن دیتابیس دارای جدول‌های داده. یک فرمان جایگزین که عمداً بخشی از کارش را جدا Commit می‌کرد، آزمون قطع را همان‌طور که باید ناموفق کرد (`dwh_and_mart_tables=DIVERGED` در `rollback.txt`).
- بخش‌های وابسته به Airflow در موتور `airflow`، روی دیتابیس متادیتای واقعی Airflow 2.10.5 و با DagRunهایی که مستقیم در متادیتا ساخته شدند (هیچ Taskی اجرا نشد): تشخیص DagRun در حال اجرا، تشخیص اجرای دستیِ روی تاریخ Batch (همچنین بعد از اینکه Backfill نوع آن را `backfill` ثبت کرده باشد)، Pause بعد از بررسی و دست‌نزدن به DAG هنگام ردشدن، خواندن وضعیت DagRun، مهلت توقف از `killed_task_cleanup_time`، نام‌بردن DagRunی که بعد از توقف هنوز `running` است و DagRun صف‌شده‌ای که با Unpause اجرا می‌شد، راهنمای جداگانه برای اجرای `running` از نوع `backfill` (که بررسیِ ردِ خود Backfill، با `no_backfills=True`، آن را نمی‌شمارد)، نام فایل لاگ هر تلاش طبق قالب خود Airflow، و رسیدن `AIRFLOW__SCHEDULER__SCHEDULE_AFTER_TASK_EXECUTION=False` به پردازهٔ Airflow.
- مسیرهای خطا روی PostgreSQL واقعی: سقف قفل Snapshot شاخص‌ها روی جدول قفل‌شده، توقف آزمایشگاه CDC وقتی نشست دیگری جدول آزمایشگاه یا یک تراکنش باز را نگه داشته، و شمردن نشست‌های نقش‌های دیگر پیش از حذف دیتابیس. همچنین تمرین بازگردانی در دیتابیس موقت: با اسکیمایی که مالکش `postgres` بود، پیش از هر حذفی و با پیام `must be able to SET ROLE "postgres"` متوقف شد و دیتابیس اصلی دست‌نخورده ماند. و Trigger آزمون تا وقتی نشست دیگری وصل بود ماند و Commit ردیف Batch دوم آن نشست را رد کرد. پیش‌بررسی آزمون قطع تنظیم Superuser روی دیتابیس و تنظیم نقش دیگری در آن را پیش از هر تغییری رد کرد؛ در یک دیتابیس آزمایشی، همان تنظیم بازگردانی `--create` را بعد از حذف متوقف کرد و دیتابیسی خالی به جا گذاشت، یعنی همان خطری که این پیش‌بررسی جلویش را می‌گیرد. اتصال Replication (walsender) هم نشست دیگر شمرده شد. تنظیم‌های خود مالک برای پارامترهایی که نامشان حروف بزرگ و کوچک دارد (`TimeZone`، `DateStyle`) رد نشدند و بازگردانی `--create` با همین نقش دوباره اعمالشان کرد. مجوز دیتابیسی که نقش دیگری با Grant Option داده بود پیش از هر تغییری رد شد و بعد از آنکه مالک خودش آن را داد پذیرفته شد؛ در یک دیتابیس آزمایشی، همان مجوز بازگردانی `--create` را بعد از حذف متوقف کرد و مجوزهای دیتابیس را به پیش‌فرض برگرداند. فرمان بازگشتی که آزمون قطع چاپ می‌کند با یک نشست باز در `dropdb` متوقف شد و چیزی را تغییر نداد، و بدون آن دیتابیس را به حالت Dump برگرداند. آزمون قطع واقعی با دیتابیس نگه‌داریِ غیرقابل‌اتصال (`RETAIL_MAINTENANCE_DB`) گفت دیتابیس تغییر نکرده است (OID یکسان) و Dump را پاک کرد؛ وقتی بعد از اولین بازگردانی متوقف شد، فرمان بازگشت در `result.txt` آمد و `dropdb` آن با همان دیتابیس نگه‌داریِ غیرقابل‌اتصال چیزی را حذف نکرد. با یک Worker Autovacuum روی دیتابیس، `dropdb --force` این نقش رد شد ولی حذف بدون `--force` (که کد اول امتحان می‌کند) آن را حذف کرد؛ با نشست خود این نقش، تلاش دوم با `--force` موفق شد. Backup/Restore هم وقتی نشست Superuser به `retail_restore` وصل بود با راهنمای حذف متوقف شد.

### CI روی Linux (`p3-ops`)

[`.github/workflows/p3-ops.yml`](../.github/workflows/p3-ops.yml) روی هر PR و هر push به `main` اجرا می‌شود که مسیرهای این بخش، `retail.common`، `sql/00_common.sql`، requirements یا خود Workflow را تغییر دهد. اجرای دستی هم با `workflow_dispatch` ممکن است. فهرست اجراها: [Actions › p3-ops](https://github.com/arman-h-alavi/retail-financial-dwh-pipeline/actions/workflows/p3-ops.yml). نتیجهٔ [اجرای ۲](https://github.com/arman-h-alavi/retail-financial-dwh-pipeline/actions/runs/47873530225) در ۲۰۲۶‑۱۲‑۰۷ روی Ubuntu 24.04 و Python 3.11، که همهٔ Jobهایش سبز بود:

| Job | چه می‌کند | نتیجه |
| --- | --- | --- |
| `unit` | `ruff`، و `tests/ops` و `tests/common` با requirements پین‌شدهٔ تیم (psycopg 3.2.3، pytest 8.3.4)، بدون Airflow | `ruff` بدون خطا؛ ۱۶۱ موفق و ۵ Skip (تست‌هایی که Airflow لازم دارند) |
| `airflow` | `tests/ops` با Airflow 2.10.5 و `bash`؛ هر Skip شکست حساب می‌شود. سپس `airflow dags backfill --dry-run` برای هر دو DAG | ۱۸۸ موفق و بدون Skip، از جمله شاخه‌های POSIX توقف پردازه‌ها؛ هر DAG سه DagRun و هر DagRun چهار Task |
| `shell` | `bash -n`، `shellcheck` و نبود CR در چهار اسکریپت | بدون یافته (shellcheck 0.9.0) |
| `integration (direct)` | PostgreSQL 16.6 با تنظیم‌های `docker-compose.yml` در Docker؛ نقش‌ها و دیتابیس‌ها مثل `01_init.sh`، به‌علاوهٔ `REPLICATION`؛ اسکیما از `sql/00_common.sql` همین ریپو با نقش `retail_etl`؛ فایل‌های مصنوعی با `MANIFEST.json` که شمارش هر Batch را عیناً از Manifest درس دارد (جمع‌ها برابر بخش ۴ قرارداد). سه سناریو برای dev و standard و Backup/Restore با فرمان بدلی، و آزمایشگاه CDC (که به فرمان‌های مرحله وابسته نیست) | همه `result=PASSED` |
| `integration (airflow)` | همان سه سناریو روی dev با موتور `airflow`: Backfill واقعی با `LocalExecutor` و متادیتای Airflow روی همان PostgreSQL | هر سه `result=PASSED`. Batch دوم در آزمون قطع سه تلاش ناموفق با فاصلهٔ ۳۰ ثانیه داشت، Batch سوم سه بار در دروازهٔ Airflow رد شد، و در اجرای مجدد اولین تلاش `transform` شکست خورد و Retry آن موفق شد. |

از Commit `e07f983` این Workflow سه کار دیگر هم دارد که در اجرای ۲ نبودند. نتیجهٔ اجرای آن‌ها هنوز در این سند ثبت نشده است (فهرست اجراها، بالا):

- در `integration (direct)`: یک `SIGTERM` واقعی به گروه پردازهٔ `transform` Batch دوم dev، وقتی نوشتنش هنوز Commit نشده است. فرمان بدلی تراکنش را با `RETAIL_OPS_MOCK_TX_DELAY` باز نگه می‌دارد و سیگنال فقط بعد از دیده‌شدن قفل نوشتن فرستاده می‌شود. انتظار: کد خروج ۱۴۳، تلاش `FAILED` با `Interrupted by signal 15`، صفر ردیف Commit‌شده، سپس Batch دوم و سوم و `report --require-complete` با کد صفر. شواهد: `evidence/signal/mock/dev/`.
- موتور `airflow` روی standard، در Job جدای `integration (airflow)`؛ dev هم Job خودش را دارد.
- Job ‏`integration (scheduler)`: `airflow dags unpause` و خود زمان‌بند با `LocalExecutor` و فرمان بدلی. روی dev و standard سه DagRun زمان‌بندی‌شده `success` شوند، هر کدام بعد از پایان قبلی شروع شده باشد، ۱۲ تلاش به ترتیب Batch و مرحله ثبت شود و `report --require-complete` کد صفر بدهد. روی dev سپس از صفر و با `FAIL_AT=transform`: DagRun دوم بعد از سه تلاش `transform` و DagRun سوم بعد از سه رد `ingest` در دروازهٔ Airflow `failed` شوند و هیچ مرحلهٔ دیگری از Batch سوم اجرا نشود؛ بعد Backfill بازیابی (بخش ۶، گام ۵) هر سه DagRun را به ترتیب `success` کند. شواهد: `evidence/scheduler/mock/<dataset>/`.

هر اجرا شواهدش را در چهار Artifact نگه می‌دارد: `p3-evidence-direct`، `p3-evidence-airflow` (dev)، `p3-evidence-airflow-standard` و `p3-evidence-scheduler`، تا ۹۰ روز، مگر تنظیم نگه‌داری مخزن کمتر باشد (اجرای ۲ هنوز دو Artifact داشت که ۱۴ روز می‌ماندند). شواهد سناریوها در `evidence/<موضوع>/<موتور>-mock/<dataset>/` است. `p3-evidence-direct` علاوه بر آن `evidence/signal/mock/dev/`، `evidence/backup/mock/` و `evidence/cdc/` را دارد. Artifactهای `airflow` و `scheduler` لاگ Taskهای Airflow را در `airflow_task_logs.tar.gz` دارند؛ در Artifact زمان‌بند، لاگ اجرای سالم dev زیر `logs/healthy_run__dag_id=retail_batch_pipeline_dev/` است، چون اجرای بعدی همان شناسه‌های اجرا را دارد. سناریوها و Backup/Restore در CI با فرمان بدلی اجرا می‌شوند: رفتار Airflow، ثبت وضعیت، دروازه، Rollback و مقایسه‌ها را روی Linux نشان می‌دهند، ولی دربارهٔ کد نفرهای ۱، ۲ و ۴ و درستی عددهای مالی چیزی نمی‌گویند.

### آنچه هنوز باید در محیط تیم اجرا شود

- **موتور `airflow` در پشتهٔ تیم.** CI این موتور را با Backfill واقعی، `LocalExecutor` و فرمان بدلی روی dev اجرا کرده است (اجرای ۲) و از Commit `e07f983` روی standard هم اجرا می‌کند (بالا). اجرای آن در Image و پیکربندی Airflow تیم (بخش ۱۲)، برای هر دو مجموعه، هنوز مانده است.
- **اجرای سه Batch با خود زمان‌بند** (`airflow dags unpause` روی دیتابیس تازه) و رفتار بخش ۴ بعد از شکست یک Batch. موتور `airflow` فقط Backfill روی DAG ‏Pause‌شده اجرا می‌کند و هیچ سناریویی این مسیر را اجرا نمی‌کند. Job ‏`integration (scheduler)` در CI آن را با فرمان بدلی اجرا می‌کند (بالا)، ولی در پشتهٔ تیم و با فرمان‌های واقعی باید یک بار دستی اجرا و خروجی `airflow dags list-runs -d <dag>` ذخیره شود. این کار را پیش از هر Backfill روی همان DAG انجام دهید: زمان‌بند برای تاریخی که DagRun دارد (از هر نوعی) اجرای تازه نمی‌سازد. اگر آزمون‌ها زودتر اجرا شده‌اند، اول `airflow dags delete <dag> --yes` همهٔ DagRunهای آن DAG را پاک می‌کند. این فرمان خود DAG را هم از متادیتا حذف می‌کند: DAG بعد از بارگذاری دوبارهٔ فایل (یا فوراً با `airflow dags reserialize`) با تنظیم پیش‌فرض `dags_are_paused_at_creation` در حالت Pause برمی‌گردد. صبر کنید تا `airflow dags list-runs -d <dag>` بدون خطا اجرا شود و بعد `airflow dags unpause <dag>` بزنید. پوشهٔ `$AIRFLOW_HOME/logs/dag_id=<dag>` را هم پاک کنید یا جای دیگری بگذارید: لاگ تلاش‌های تازه با همان نام به انتهای فایل‌های قبلی اضافه می‌شود؛ آزمون‌ها فقط بخش تازه را می‌خوانند، ولی UI هر دو اجرا را پشت هم نشان می‌دهد. بعد از این نمایش، دیتابیس را برای آزمون قطع دوباره خالی بسازید (بخش ۱۴، گام ۵).
- **شواهد ماندگار «خطای گذرا با Retry حل می‌شود» در خود Airflow.** CI این را روی Linux نشان داده است (`evidence/rerun/airflow-mock/dev/transform_attempts.tsv` در Artifact `p3-evidence-airflow`)، ولی Artifact بعد از مدت نگه‌داری‌اش پاک می‌شود (اجرای ۲: ۱۴ روز؛ از Commit `e07f983`: تا ۹۰ روز) و شواهد Commit‌شدهٔ این مورد هنوز از موتور `direct` است که فاصلهٔ Retry را شبیه‌سازی نمی‌کند. برای شواهد ماندگار، یا پوشه‌های `evidence/*/airflow-mock/` همان Artifact را زیر `docs/evidence/` Commit کنید، یا در پشتهٔ تیم پیش از بارگذاری دادهٔ واقعی (دیتابیس خالی با `mock_stage init`) یک بار `DATASET=dev bash scripts/test_interrupt_backfill.sh --mock` و سپس `DATASET=dev bash scripts/test_rerun_batch2.sh --mock` را با موتور پیش‌فرض اجرا کنید؛ `docs/evidence/rerun/airflow-mock/dev/transform_attempts.tsv` باید یک `FAILED` و سپس یک `SUCCESS` نشان دهد. بعد از آن، پیش از آزمون‌های حالت تیمی، ردیف‌ها و جدول‌های بدلی را پاک کنید (`DATASET=dev python -m retail.ops.mock_stage reset --yes` و سپس `DATASET=dev python -m retail.ops.mock_stage drop`)؛ آزمون قطع حالت تیمی `ops.pipeline_run` خالی می‌خواهد.
- **رفتار سیگنال‌ها روی Linux**: توقف Task از UI و با `SIGTERM`، توقف گروه پردازهٔ Backfill در موتور `airflow` وقتی گامی از سقف بگذرد، و قطع ترمینال (`SIGHUP`، که دو بار می‌رسد) با و بدون `nohup`. منطق همه تست واحد دارد و این تست‌ها، از جمله تستی که رسیدن سیگنال توقف را وسط اجرای یک پردازهٔ واقعی شبیه‌سازی می‌کند، روی Windows و در CI روی Linux موفق‌اند. از Commit `e07f983`، CI یک `SIGTERM` واقعی هم به گروه پردازهٔ یک `transform` در حال اجرا می‌فرستد (بالا)، همان کاری که Airflow هنگام توقف Task با فرمان می‌کند، ولی بیرون از Airflow. توقف از UI، توقف گروه پردازهٔ Backfill وقتی گامی از سقف بگذرد و قطع ترمینال هنوز در یک اجرای واقعی امتحان نشده‌اند.
- **همهٔ آزمون‌ها با فرمان‌های واقعی** نفرهای ۱، ۲ و ۴ و با `scripts/snapshot_kpis.sql` واقعی، برای هر دو مجموعه و در پشتهٔ تیم. شواهد فعلی سناریوها و Backup/Restore، چه از Windows و چه از CI، از فرمان بدلی‌اند و دربارهٔ درستی عددهای مالی چیزی نمی‌گویند.

بعد از ادغام، همان جدول بخش ۷.۲ را بدون `--mock` و با موتور پیش‌فرض اجرا کنید (روال کامل در بخش ۱۴). شواهد در `docs/evidence/<موضوع>/airflow-team/<dataset>/` و `docs/evidence/backup/team/` نوشته می‌شوند.

## ۹. آزمایشگاه CDC (آزمون پذیرش ۷)

```bash
bash cdc_lab/run_lab.sh            # شواهد در docs/evidence/cdc/
```

اسکریپت در `retail_lab` این کارها را می‌کند:

1. پیش‌شرط‌ها را بررسی می‌کند: `wal_level=logical`، نقش دارای `REPLICATION` و یک Slot آزاد. در نبود هرکدام با پیام روشن متوقف می‌شود.
2. جدول `cdc_lab.customer_contact(id, customer_id, email, updated_at)` را با `REPLICA IDENTITY FULL` می‌سازد (`sql/90_cdc_lab.sql`).
3. یک Slot منطقی **موقت** با پلاگین `test_decoding` می‌سازد.
4. یک `INSERT`، یک `UPDATE` و یک `DELETE` در سه تراکنش جدا اجرا می‌کند.
5. تغییرها را با `pg_logical_slot_get_changes` می‌خواند و ردیف‌های همین اجرا را با `lsn` و `xid` ذخیره می‌کند. خروجی فیلتر شده است: فقط ردیف‌های جدول آزمایشگاه که شناسهٔ همین اجرا را دارند، بدون خط‌های `BEGIN` و `COMMIT`. دلیل: Slot تغییرهای همهٔ جدول‌های دیتابیس را می‌بیند و شواهد نباید به کار هم‌زمان دیگران وابسته باشد.
6. Slot را حذف و حذف‌شدنش را بررسی می‌کند.
7. خروجی را می‌سنجد: دقیقاً سه رخداد، هرکدام با LSN؛ `INSERT` با ردیف جدید؛ `UPDATE` با مقدار قبل (`old-key`) و بعد (`new-tuple`)؛ `DELETE` با ردیف حذف‌شده.

لاگ‌ها فقط وقتی به پوشهٔ شواهد می‌روند که همهٔ بررسی‌ها موفق باشند؛ اجرای ناموفق شواهد قبلی را تغییر نمی‌دهد. `setup.log` و `logical_decoding.log` فرمان‌ها و خروجی آن‌ها (از جمله `SHOW wal_level`) را دارند و `summary.txt` نتیجهٔ بررسی‌ها را.

چند نکتهٔ عملی:

- ساخت Slot منطقی منتظر می‌ماند تا همهٔ تراکنش‌های باز خوشه تمام شوند. اگر یک بارگذاری ETL هم‌زمان در جریان باشد، اسکریپت بعد از `CDC_LAB_TIMEOUT` (پیش‌فرض `120s`) با پیام راهنما متوقف می‌شود. آزمایشگاه و Airflow را نوبتی اجرا کنید.
- همین سقف برای ساخت جدول آزمایشگاه هم هست: `ALTER TABLE … REPLICA IDENTITY FULL` منتظر هر نشستی می‌ماند که هنوز با آن جدول کار می‌کند (تراکنش باز در `retail_lab`).
- فایل `sql/90_cdc_lab.sql` از راه ورودی استاندارد به `psql` داده می‌شود تا مسیر محلی فایل در پیام‌های `NOTICE` لاگ شواهد نیاید.
- `REPLICA IDENTITY FULL` باعث می‌شود مقدار قبلی همهٔ ستون‌ها در `UPDATE` و `DELETE` در WAL نوشته شود. بدون آن فقط کلید اصلی دیده می‌شود.
- **Slot رهاشده خطرناک است.** PostgreSQL فایل‌های WAL را تا وقتی یک Slot آن‌ها را مصرف نکرده نگه می‌دارد. Slot ماندگاری که مصرف‌کننده ندارد باعث می‌شود WAL بی‌وقفه انباشته شود و دیسک پر شود. به همین دلیل Slot این آزمایشگاه موقت است (با بسته‌شدن نشست حذف می‌شود) و اسکریپت حذف آن را هم بررسی می‌کند. در محیط واقعی باید `pg_replication_slots` پایش شود و `max_slot_wal_keep_size` تنظیم شود.

### CDC مبتنی بر Log در برابر Batch و Polling

| | CDC مبتنی بر Log | Batch فایل (روش این پروژه) | Polling جدول |
| --- | --- | --- | --- |
| منبع تغییر | WAL، بعد از Commit | فایل‌های تحویلی هر دوره | کوئری دوره‌ای روی جدول (مثلاً با `updated_at`) |
| تأخیر | نزدیک به لحظه | یک دوره | یک فاصلهٔ Polling |
| حذف ردیف | دیده می‌شود | فقط اگر در فایل بیاید | دیده نمی‌شود، مگر با حذف نرم |
| تغییرهای میانی | همه، به ترتیب Commit | فقط وضعیت پایان دوره | فقط آخرین وضعیت بین دو خواندن |
| بار روی منبع | خواندن WAL | ندارد | کوئری‌های تکراری |
| هزینهٔ عملیاتی | Slot، نگهداری WAL، مدیریت تغییر Schema | کم | کم |

### اگر `oltp.customer` با CDC به `dim_customer` می‌رسید

- ابتدا یک Snapshot سازگار از `oltp.customer` همراه با موقعیت LSN همان لحظه لازم است؛ مصرف‌کننده از همان LSN ادامه می‌دهد تا هیچ تغییری جا نیفتد یا دوبار اعمال نشود.
- مصرف‌کننده تغییرهای Commit‌شده را به ترتیب می‌خواند. برای تغییر واقعی `segment`، نسخهٔ باز `dim_customer` را می‌بندد (`valid_to` برابر زمان مؤثر و `is_current=false`) و نسخهٔ جدید را با بازهٔ نیم‌باز درج می‌کند؛ همان منطق SCD2 فعلی، ولی رخدادمحور.
- موقعیت پردازش‌شده (LSN) باید در همان تراکنشِ اعمال تغییر ذخیره شود تا بازپخش بعد از خطا Idempotent باشد.
- زمان مؤثر تغییر باید از دادهٔ دامنه بیاید (مثل `effective_ts` در `customer_segment_history`)، نه از زمان Commit؛ وگرنه سفارش‌ها به نسخهٔ اشتباه مشتری در `order_ts` وصل می‌شوند.
- هزینه‌ها: پایش Slot و حجم WAL، مدیریت تغییر Schema و یک مصرف‌کنندهٔ همیشه‌روشن. برای این پروژه که داده در سه Batch فایل می‌رسد، CDC سودی ندارد و فقط به‌صورت آزمایشگاهی نشان داده شده است.

## ۱۰. RCA

سناریو، لاگ‌ها، علت ریشه‌ای، اصلاح، آزمون مجدد و اقدام پیشگیرانه در [evidence/rca/RCA.md](evidence/rca/RCA.md) آمده است. فرمان تکرار آن در بخش ۷.۲ است.

## ۱۱. Backup/Restore

```bash
bash scripts/backup_restore.sh            # حالت تیمی؛ شواهد در docs/evidence/backup/team/
bash scripts/backup_restore.sh --mock     # حالت بدلی؛ شواهد در docs/evidence/backup/mock/
```

1. نسخهٔ `pg_dump` و `pg_restore` با نسخهٔ اصلی سرور مقایسه می‌شود. ابزار نسخهٔ دیگر پذیرفته نمی‌شود؛ برای نمونه `pg_restore` نسخهٔ ۱۷ تنظیمی می‌فرستد که سرور ۱۶ رد می‌کند.
2. در `retail_dev` یک Snapshot صادر می‌شود (`pg_export_snapshot`) و `pg_dump -Fc --snapshot` از همان Snapshot Dump می‌گیرد. شمارش جدول‌ها و Snapshot شاخص‌های مبدأ هم از همان Snapshot خوانده می‌شوند؛ پس `INSERT`، `UPDATE` یا `DELETE` هم‌زمان در مبدأ مبنای مقایسه را عوض نمی‌کند. این تضمین برای `TRUNCATE`، `DROP` و `REFRESH MATERIALIZED VIEW` برقرار نیست (جدول را قفل یا بازنویسی می‌کنند)؛ به همین دلیل آزمون را وقتی اجرا کنید که هیچ Batchی در حال بارگذاری نیست.
3. دیتابیس موقت `retail_restore` با `createdb -T template0` ساخته می‌شود تا چیزی جز محتوای Dump در آن نباشد (`template1` ممکن است اشیای محلی داشته باشد). `pg_restore --exit-on-error --single-transaction` Dump را در آن بازیابی می‌کند: یا همهٔ Dump می‌نشیند یا هیچ، و اولین خطا آزمون را ناموفق می‌کند.
4. شمارش ردیف **همهٔ** جدول‌های اسکیماهای `raw`، `stg`، `oltp`، `dwh`، `mart` و `ops` و Snapshot شاخص‌ها بین `retail_dev` و `retail_restore` مقایسه می‌شود.
5. `retail_restore` اول با `dropdb --if-exists` (بدون `--force`) حذف می‌شود. دیتابیسی که تازه بازیابی شده Autovacuum را به خود می‌کشد؛ `DROP DATABASE` بدون `--force` Worker آن را خودش متوقف می‌کند و تا ۵ ثانیه منتظر نشست‌های دیگر می‌ماند، ولی `--force` برای نقشی بدون `pg_signal_backend` همان Worker را مانع می‌بیند و هیچ چیز حذف نمی‌شود. اگر نشستی مانده باشد، تلاش دوم با `--force` نشست‌های بازماندهٔ خود `retail_etl` (مثلاً یک ابزار گرافیکی با همین نقش) را می‌بندد. نشست Superuser یا نقش‌های دیگر را `retail_etl` نمی‌تواند ببندد: آن‌ها باید پیش از آزمون بسته شوند؛ وگرنه آزمون با پیامی که همین را می‌گوید ناموفق می‌شود و `retail_restore` می‌ماند (حذف با Superuser: `dropdb --force retail_restore`). دیتابیس موقت `retail_<ds>_reset_rehearsal` آزمون قطع هم به همین ترتیب حذف می‌شود. فایل Dump در پوشهٔ موقت سیستم است و بعد از آزمون پاک می‌شود؛ هرگز وارد Git نمی‌شود.

`summary.txt` نتیجه، نسخه‌ها، `backup_seconds`، `restore_seconds`، `dump_bytes`، تعداد جدول و ردیف مقایسه‌شده و نتیجهٔ هر دو مقایسه را دارد. اگر اجرای قبلی نیمه‌کاره مانده و `retail_restore` باقی است، آزمون شروع نمی‌شود مگر با `--replace-existing`. در حالت تیمی، اگر `dwh.fact_sales` خالی باشد آزمون شروع نمی‌شود.

این آزمون ثابت می‌کند که Dump قابل بازیابی است و شمارش ردیف همهٔ جدول‌ها و Snapshot شاخص‌های نسخهٔ بازیابی‌شده با مبدأ برابر است (مقایسهٔ ردیف‌به‌ردیف انجام نمی‌شود). زمان‌بندی Backup، نگهداری نسخه‌ها و بازیابی تا یک لحظهٔ مشخص (PITR) در دامنهٔ این پروژه نیست.

## ۱۲. تحویل به هم‌تیمی‌ها

### نفر ۵ (زیرساخت)

| موضوع | نیاز |
| --- | --- |
| Image سرویس‌های Airflow | Airflow سری ۲.۱۰ (نسخهٔ Pin‌شدهٔ تیم)، Python 3.11، پکیج پروژه نصب‌شده، `psycopg` ۳، `bash`، `pytest` (نسخهٔ پین‌شدهٔ `requirements.txt`، برای گام ۳ بخش ۱۴) و **`postgresql-client-16`** (`psql`، `pg_dump`، `pg_restore`، `createdb`، `dropdb`). نسخهٔ این ابزارها در Image رسمی Airflow ثابت نیست و ممکن است جدیدتر از سرور باشد؛ `pg_restore` نسخهٔ ۱۷ روی سرور ۱۶ خطا می‌دهد و آزمون‌ها ابزار نسخهٔ دیگر را نمی‌پذیرند. پکیج را editable از ریپوی Mount‌شده نصب کنید یا Image را بعد از هر Merge دوباره بسازید، تا `retail.ops` نصب‌شده با `dags/` یکی باشد (DAG پرچم‌هایی مثل `--require-previous-batch` به `run_stage` می‌دهد). `python` روی PATH کاربر Task و پوستهٔ سناریوها همان مفسری باشد که `retail` و `airflow` را دارد. Taskها در همین Image اجرا می‌شوند، نه در کانتینر `etl`؛ پس هر کتابخانه‌ای که فرمان‌های مرحله import می‌کنند (صاحب هر فرمان اعلامش می‌کند) اینجا هم نصب شود. `docker-compose.yml` فعلی هنوز سرویس Airflow ندارد (فقط `postgres`، `etl` و `api`). نصبی که CI همین بخش با آن سبز است: `apache-airflow[postgres]==2.10.5` با `--constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt`، سپس `psycopg[binary]==3.2.3` و `pytest==8.3.4` **بدون** Constraint، و پروژه با `pip install --no-deps -e .` (یا `PYTHONPATH=<ریپو>/src`). کل `requirements.txt` را زیر همان Constraint نصب نکنید: `httpx` (0.28.1 در برابر 0.27.0) و `ruff` (0.8.4 در برابر 0.5.5) با آن تعارض دارند. در Dockerfile ‏`ENV PATH=/usr/lib/postgresql/16/bin:$PATH` بگذارید و Build را با بررسی اینکه `pg_dump --version` نسخهٔ ۱۶ است شکست‌پذیر کنید. |
| پیکربندی Airflow | `LocalExecutor`، نه Celery که Compose رسمی پیش‌فرض دارد: سناریوها `DATA_DIR` آزمون RCA و متغیرهای فرمان بدلی را فقط از راه محیط پردازهٔ `airflow dags backfill` به Taskها می‌رسانند. متادیتای ماندگار در دیتابیس `airflow` روی PostgreSQL، `AIRFLOW__CORE__LOAD_EXAMPLES=False` و پوشهٔ `dags/` در `AIRFLOW__CORE__DAGS_FOLDER`. `dags_are_paused_at_creation` و `log_filename_template` مقدار پیش‌فرض داشته باشند و لاگ Taskها محلی بماند (نه Remote)، چون آزمون‌ها لاگ هر تلاش را از همان‌جا می‌خوانند. وب‌سرور (`airflow-webserver:8080` روی 127.0.0.1) با حساب تیم، برای علامت‌زدن DagRun گیرکرده در Browse > DAG Runs. `AIRFLOW__CORE__EXECUTOR=LocalExecutor` در محیط مشترک **همهٔ** سرویس‌های Airflow باشد، `airflow-cli` هم، چون سناریوها Backfill را از همان‌جا اجرا می‌کنند و فقط با این Executor آزموده شده‌اند. اتصال متادیتا مثل CI: `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://retail_etl:${RETAIL_ETL_PASSWORD}@postgres:5432/airflow` (یا نقش جدایی برای Airflow). `user: "${AIRFLOW_UID}:0"` و یک Volume برای `logs/`. پیشنهادهای اختیاری، به تصمیم شما: Healthcheck زمان‌بند روی `:8974/health` با `AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK=True` و وب‌سرور روی `:8080/health` (در این شاخه اجرا نشده‌اند)، سقف `cpus` و `mem_limit`، کلیدهای Fernet و Secret وب‌سرور، کاربر Admin و سرویس `airflow-init`. |
| `retail.common` | اسکلت روی `main` است و import آن نه به دیتابیس وصل می‌شود و نه `.env` می‌خواهد، ولی با بخش ۶ قرارداد فرق دارد. `dbname()` دارد به‌جای `db_name(ds=None)`. `data_dir()` آرگومان ندارد، `DATA_ROOT` را می‌خواند (پیش‌فرض: مسیر نسبی `data`) و برای هر مجموعه‌ای جز `standard` پوشهٔ `dev` را می‌دهد. `connect(readonly=False, autocommit=False)` همیشه به دیتابیس `DATASET` وصل می‌شود، نقش را ثابت `retail_etl` (یا `retail_ro`) می‌گیرد، رمز را از `RETAIL_ETL_PASSWORD` می‌خواند و `PGUSER` و `PGPASSWORD` را نادیده می‌گیرد. `retail.ops` از راه `src/retail/ops/common_api.py` با هر دو شکل کار می‌کند، ولی کد نفرهای ۱، ۲ و ۴ که طبق قرارداد نوشته شود می‌شکند؛ برای نمونه `connect("dev")` در اسکلت یعنی `readonly=True` و یک نشست فقط‌خواندنی با نقش `retail_ro`. پس اسکلت را با بخش ۶ هم‌شکل کنید، یا تیم قرارداد را رسماً عوض کند. در هر دو حالت این شرط‌ها بمانند: `dataset()` و `data_dir()` در هر فراخوانی محیط پردازه را بخوانند و متغیری که در محیط هست بر `.env` مقدم باشد (آزمون RCA پوشهٔ داده را برای Taskها عوض می‌کند)؛ `connect()` هر بار اتصال تازهٔ psycopg 3 بدهد، با autocommit خاموش و ردیف tuple پیش‌فرض؛ `with connect() as conn` در پایان Commit کند (در خطا Rollback) و نشست را ببندد؛ خطای اتصال `psycopg.OperationalError` باشد؛ و `emit_summary` هر نام مرحله‌ای را بپذیرد (فرمان بدلی `mart` می‌فرستد). `emit_summary` اسکلت کلید `dataset` نمونهٔ بخش ۸.۲ قرارداد را نمی‌نویسد؛ `run_stage` به آن نیازی ندارد، ولی خلاصهٔ همهٔ فرمان‌های تیم از نمونهٔ قرارداد فرق خواهد داشت. |
| DDL اسکیمای `ops` | `sql/00_common.sql` خودش را جای‌نگهدار می‌نامد. `ops.pipeline_run` را عیناً طبق بخش ۷.۵ قرارداد بسازید: آنجا `batch_id` از نوع `smallint` است، `stage` قید `CHECK` چهار مرحله را دارد و `started_at` مقدار پیش‌فرض ندارد. `retail.ops` با هر دو شکل کار می‌کند و CI این بخش روی همین فایل فعلی اجرا می‌شود، ولی مرجع قرارداد است. `ops.file_load` و `ops.reconciliation_result` هم در کلید و نام ستون‌ها با بخش ۷.۵ فرق دارند؛ این دو به نفرهای ۱ و ۴ مربوط‌اند. ویوی `ops.v_last_success` را یا با همین ستون‌ها نگه دارید، `(batch_id, stage, last_success_at)`، یا از `00_common.sql` بردارید: `retail.ops.views` آن را می‌سازد و `CREATE OR REPLACE VIEW` نام ستون را عوض نمی‌کند، پس هر تعریف دیگری نصب ویوها را می‌شکند. |
| `docker/initdb/01_init.sh` | نقش `retail_etl` را بدون `REPLICATION` می‌سازد، در حالی که آزمایشگاه CDC (آزمون ۷) آن را لازم دارد: `CREATE ROLE retail_etl LOGIN PASSWORD … CREATEDB REPLICATION`. همچنین `00_common.sql` را با `psql -h localhost` اجرا می‌کند. سرور موقتی که Image رسمی `postgres` برای init بالا می‌آورد به TCP گوش نمی‌دهد (`listen_addresses=''` در تابع `docker_temp_server_start` فایل `docker-entrypoint.sh`)، پس این خط باید با Connection refused شکست بخورد. آن‌وقت init نیمه‌کاره می‌ماند: نقش‌ها و دیتابیس‌ها ساخته شده‌اند ولی اسکیماها و مجوزها نه، و چون Volume دیگر خالی نیست، راه‌اندازی بعدی کانتینر init را تکرار نمی‌کند. همین فرمان بدون `-h localhost`، از راه Unix socket و با همان نقش، اجرا می‌شود. این نتیجه از خواندن `docker-entrypoint.sh` است، نه از اجرای Compose. Volumeی که پیش از اصلاح ساخته شده init را تکرار نمی‌کند؛ آنجا یک بار با Superuser: `docker compose exec postgres psql -U postgres -c 'ALTER ROLE retail_etl REPLICATION'`. روال init و reset یک مجموعه (ردیف «ترتیب راه‌اندازی»؛ `Makefile` فعلی فقط `up`، `down`، `psql`، `lint`، `test` و `run` دارد) مجوزهای `retail_ro` را دوباره بدهد و گام‌های Python را با `docker compose run --rm` اجرا کند. بررسی پذیرش: بعد از `make up` و همان init، ویوهای `ops.v_last_success` و `ops.v_pipeline_status` در هر دو دیتابیس مجموعه باشند و `SELECT rolreplication FROM pg_roles WHERE rolname = 'retail_etl'` مقدار `t` بدهد. |
| محیط سرویس‌ها | متغیر محیطی واقعی، هم در سرویس Scheduler (Taskهای `LocalExecutor` آن را به ارث می‌برند) و هم در پوسته‌ای که سناریوها را اجرا می‌کند: `PGHOST`، `PGPORT`، `PGUSER=retail_etl`، `PGPASSWORD` (یا `~/.pgpass`) و `DATA_DIR` با مسیر مطلق. ابزارهای PostgreSQL و اتصال Backup به `retail_restore` از `retail.common` نمی‌گذرند و فقط همین‌ها را می‌خوانند. `.env.example` فعلی از این‌ها فقط `PGHOST` و `PGPORT` را دارد و `API_PGUSER` و `API_PGPASSWORD` بخش ۶ قرارداد را هم ندارد؛ اضافه‌شان کنید. تا وقتی اسکلت `retail.common` عوض نشده، `PGPASSWORD` همان مقدار `RETAIL_ETL_PASSWORD` را داشته باشد و `DATA_ROOT` همان مسیر `DATA_DIR` را (بخش ۱۳). `RETAIL_OPS_MOCK` **نباید** تنظیم شود. `RETAIL_PROJECT_ROOT` را روی ریشهٔ ریپوی Mount‌شده بگذارید: BashOperator هر Task را در یک پوشهٔ موقت اجرا می‌کند و فرمانی که فایلی از `sql/` را نسبت به پوشهٔ کاری باز کند فقط داخل Airflow شکست می‌خورد. |
| کانتینر سناریوها و ریشهٔ ریپو | سناریوها (موتور پیش‌فرض `airflow`) در کانتینر Scheduler اجرا می‌شوند، یا در سرویس `airflow-cli` با همان Image، پیکربندی، Volumeها و محیط؛ کانتینر `etl` موتور `airflow` را ندارد. آنجا یک نسخه از ریپو با `dags/`، `scripts/`، `cdc_lab/`، `sql/` و `docs/evidence/` باشد که کاربر کانتینر بتواند در آن بنویسد (روی میزبان Linux، `AIRFLOW_UID` برابر مالک فایل‌ها) و `dags/` آن همان `DAGS_FOLDER` زمان‌بند باشد؛ آزمون‌ها شواهد را در `docs/evidence/` می‌نویسند. |
| دادهٔ درس | دادهٔ نسخهٔ ۲، بدون تغییر، در Scheduler و کانتینر سناریوها در `DATA_DIR/dev/` و `DATA_DIR/standard/`، هر کدام با `MANIFEST.json` خودش (فقط‌خواندنی کافی است). پوشهٔ موقت کانتینر سناریوها قابل نوشتن باشد و دست‌کم ۱۰۰ مگابایت جا داشته باشد: RCA یک نسخه از پوشهٔ مجموعه (برای `standard` حدود ۲۸ مگابایت) و آزمون قطع و Backup فایل Dump را آنجا می‌گذارند. `tools/verify_integrity.py` بدون تغییر از بستهٔ درس (اقدام پیشگیرانهٔ RCA). پوشهٔ `tools/` هنوز در ریپو نیست، در حالی که `docker/Dockerfile` آن را کپی می‌کند (`COPY tools ./tools`) و بدون آن Build شکست می‌خورد. |
| PostgreSQL | نسخهٔ ۱۶، `wal_level=logical` (فقط با ری‌استارت عوض می‌شود؛ از روز اول تنظیم شود)، دست‌کم یک Replication Slot آزاد، پلاگین `test_decoding` (جزو contrib؛ در Image رسمی `postgres` موجود است) و دیتابیس `retail_lab` که `retail_etl` در آن اجازهٔ ساخت شیء دارد. `docker-compose.yml` و `01_init.sh` فعلی همهٔ این‌ها را دارند. |
| نقش `retail_etl` | `LOGIN`، `CREATEDB` (آزمون قطع و Backup) و `REPLICATION` (آزمایشگاه CDC). مالک `retail_dev` و `retail_standard` و **همهٔ اسکیماها و اشیای آن‌ها**، نه فقط `ops`: آزمون قطع و Backup دیتابیس را با `pg_restore` بازمی‌گردانند و `pg_restore` مالک هر شیء را دوباره تنظیم می‌کند، که `retail_etl` فقط برای اشیای خودش می‌تواند. پس `sql/00_common.sql` و init مرحله‌ها با همین نقش اجرا شوند (نه از `docker-entrypoint-initdb.d` با `POSTGRES_USER`)، یا مالکیت بعد از آن با `ALTER … OWNER TO retail_etl` منتقل شود. باید (با `CONNECT` و `pg_hba`) به `postgres` هم وصل شود، که `createdb`، `dropdb` و `pg_restore --create` برای ساخت و حذف دیتابیس به آن وصل می‌شوند (بخش ۱۳)، و به دیتابیس‌های موقت `retail_restore` و `retail_<ds>_reset_rehearsal`، که در فهرست دیتابیس‌های قرارداد نیستند. |
| دیتابیس‌های مجموعه | تنظیم‌ها و مجوزهای سطح دیتابیس باید با نقش `retail_etl` قابل اعمال باشند: بدون `ALTER DATABASE … SET` برای پارامترهای مخصوص Superuser، بدون `ALTER ROLE <نقش دیگر> IN DATABASE … SET`، بدون مجوزی روی خود دیتابیس که نقش دیگری با `WITH GRANT OPTION` داده باشد (مجوزها را مالک یا Superuser بدهد)، و دیتابیس در Tablespaceی که `retail_etl` در آن اجازهٔ ساخت دارد؛ وگرنه آزمون قطع پیش از هر تغییری متوقف می‌شود. Extensionی که فقط Superuser می‌سازد (مثل `pg_stat_statements` برای بنچمارک، `dblink` یا `postgres_fdw`) نه در این دو دیتابیس باشد و نه در `template1`؛ آن را در `postgres` یا دیتابیس جدای بنچمارک بسازید، چون `pg_restore` با نقش `retail_etl` نمی‌تواند دوباره بسازدش. Encoding و Collation این دو دیتابیس همان پیش‌فرض کلاستر باشد، چون Backup نسخهٔ بازیابی‌شده را از `template0` می‌سازد. |
| ترتیب راه‌اندازی | `sql/00_common.sql` (عیناً طبق بخش ۷.۵ قرارداد، با نقش `retail_etl`) ← ساخت نقش `retail_ro` (با نقش مدیر) ← برای هر مجموعه `DATASET=<ds> python -m retail.ops.views` (با نقش `retail_etl`). init یک مجموعه باید روی کلاستر در حال کار هم تکرارپذیر باشد، بدون حذف Volume (که متادیتای Airflow و مجموعهٔ دیگر را هم پاک می‌کند): `dropdb` ← `createdb -O retail_etl -T template0` ← `sql/00_common.sql` ← سه فرمان init ← ویوها (بخش ۱۴، گام‌های ۲ و ۵). هر کار دیگری که init نفر ۵ داخل دیتابیس مجموعه انجام می‌دهد (مجوزهای `retail_ro`، Default Privileges، Extension، تنظیم) باید در همین روال یا اسکریپتی از نفر ۵ باشد. |
| Git | `.gitattributes` ریشه `*.sh text eol=lf` را دارد؛ اسکریپت‌های `scripts/` با پایان خط CRLF در کانتینر اجرا نمی‌شوند. (`cdc_lab/.gitattributes` همین را برای پوشهٔ خودش دارد.) `.gitignore` فعلی هیچ‌کدام از فایل‌هایی را که آزمون‌ها زیر `docs/evidence/` می‌نویسند نادیده نمی‌گیرد و باید همین‌طور بماند. اگر قاعده‌ای مثل `*.log` اضافه شود، فایل `.log` تازه‌ای که آزمون‌ها آنجا بسازند بی‌صدا Commit نمی‌شود، مگر اینکه بعدش `!docs/evidence/**` بیاید. (دو لاگ فعلی آزمایشگاه CDC، `logical_decoding.log` و `setup.log`، Track شده‌اند و `.gitignore` روی آن‌ها اثری ندارد.) شش فایل `.pyc` زیر `src/retail/__pycache__/`، `src/retail/common/__pycache__/` و `tests/common/__pycache__/` Commit شده‌اند؛ با `git rm -r --cached` حذفشان کنید (`.gitignore` جلوی برگشتنشان را می‌گیرد). |
| CI | این شاخه `.github/workflows/p3-ops.yml` را اضافه می‌کند (بخش ۸): تست‌ها با requirements پین‌شدهٔ تیم و `ruff`؛ تست‌ها با Airflow 2.10.5 که هیچ Skipی را نمی‌پذیرد، به‌همراه Dry run هر دو DAG؛ `shellcheck`؛ و روی PostgreSQL 16.6 با فرمان بدلی: سناریوها در هر دو موتور (موتور `airflow` برای dev و standard)، `SIGTERM` واقعی به مرحلهٔ در حال اجرا، و خود زمان‌بند بعد از Unpause. پوشهٔ `.github/` مال شماست؛ این فایل را در بازبینی PR بپذیرید یا رد کنید. وقتی `ci.yml` (#3) ساخته شد، این Jobها را می‌توانید در آن ادغام کنید، به شرطی که Job ‏Airflow و شرط «بدون Skip» بماند. `ruff` با قواعد `pyproject.toml` اجرا می‌شود. قاعدهٔ طول خط (E501) در آن فعال نیست و بعضی خط‌های این بسته تا ۱۳۱ نویسه‌اند؛ اگر فعالش می‌کنید، اول با تیم توافق کنید. |
| Job تیمی در `ci.yml` (#3) | `p3-ops.yml` عمداً فقط مسیرهای نفر ۳ را می‌پاید و فرمان بدلی اجرا می‌کند. Jobی که کد واقعی تیم را می‌آزماید جایش در `ci.yml` شماست: همان PostgreSQL 16.6 و ترتیب راه‌اندازی پایین، دادهٔ dev ساخته‌شده با مولد بستهٔ درس اگر تیم آن را کنار `tools/verify_integrity.py` بگذارد (`python -I generate.py retail --rows 10000 --seed 42 --out <پوشه>` هر ۱۴ هش `MANIFEST.json` نسخهٔ dev را عیناً بازتولید کرد)، سه سناریو **بدون** `--mock` با موتور `direct`، Backup/Restore، و بارگذاری پوشهٔ شواهد به‌صورت Artifact. تا وقتی `src/retail/ingest`، `src/retail/dwh`، `src/retail/mart`، `src/retail/recon` و `scripts/snapshot_kpis.sql` روی `main` نیستند، Job با شرط وجود همین مسیرها اجرا نشود. بازبینی آن با نفر ۳. |
| `scripts/run_pipeline.sh` (#5) | اگر از Airflow می‌گذرد: `airflow dags unpause`، یا Backfill کل بازه روی DAG ‏Pause‌شده (بخش ۲). اگر فرمان‌ها را مستقیم اجرا می‌کند: هر مرحله با `run_stage` و همان آرگومان‌های DAG (مرجع: نمونهٔ بخش ۲ و `stage_argv` در `src/retail/ops/acceptance.py`)، تا هر تلاش ثبت شود. کد خروج `run_stage`: صفر موفق، کد خود فرمان در شکست، ۳ برای Blocked و `128+N` برای توقف با سیگنال. `Backfill cannot be created` با کد صفر هم شکست است. پیش از شروع `report --last-run-id` را نگه دارید و در پایان `report --require-complete --since <همان مقدار>` را بزنید (بخش ۵)؛ کد خروج اسکریپت همان کد این فرمان باشد. تحویل تا روز ۵ یا ۶، تا نفر ۳ در روز ۶ و ۷ آن را با DAG و آزمون‌ها هماهنگ کند. |
| بنچمارک (#6) | مدت و توان هر مرحله از **اولین** تلاش موفق هر Batch و مرحله: `SELECT DISTINCT ON (batch_id, stage) batch_id, stage, duration_s, rows_in, round(rows_in / NULLIF(duration_s, 0), 1) AS rows_per_s FROM ops.pipeline_run WHERE status = 'SUCCESS' ORDER BY batch_id, stage, run_id;`. بعد از بازهٔ ۲ (پایین، «پیش‌نویس ترتیب بازه‌ها») این‌ها بارگذاری‌های اول آزمون قطع‌اند. آخرین تلاش موفق Batch دوم اجرای مجدد RCA است که بعد از Batch سوم و روی دادهٔ موجود انجام می‌شود و زمان بارگذاری اول را نشان نمی‌دهد. اگر بنچمارک اجرای تازهٔ خودش را دارد، پیش از آن `report --last-run-id` را نگه دارید و فقط ردیف‌های با `run_id` بزرگ‌تر را بخوانید. مدت `transform` هر دو فرمانش را در بر می‌گیرد و شمارشش مال `dwh load` است (بخش ۵). بنچمارک در بازهٔ انحصاری همان مجموعه اجرا شود (پایین، «همهٔ تیم»). |
| پذیرش پشتهٔ Airflow | پیش از تحویل، در کانتینر Scheduler: `airflow dags list` هر دو DAG را نشان دهد و `airflow dags list-import-errors` خالی باشد؛ `python -m pytest tests/ops` بدون هیچ Skip؛ سپس با API متوقف و `/usr/lib/postgresql/16/bin` در ابتدای PATH: ویوها، `DATASET=dev python -m retail.ops.mock_stage init` و `DATASET=dev bash scripts/test_interrupt_backfill.sh --mock --evidence /tmp/p3_stack_check` (پوشه‌ای بیرون از `docs/evidence/`). بعد پاک‌سازی: `DATASET=dev python -m retail.ops.mock_stage reset --yes`، `DATASET=dev python -m retail.ops.mock_stage drop`، `airflow dags delete retail_batch_pipeline_dev --yes`، `airflow dags reserialize` و جابه‌جایی پوشهٔ `$AIRFLOW_HOME/logs/dag_id=retail_batch_pipeline_dev`. |
| هنگام آزمون‌های مخرب | سرویس API را برای آزمون قطع متوقف کنید؛ دیتابیس مجموعه حذف و دوباره ساخته می‌شود (پیش از آن دیتابیس موقت `retail_<ds>_reset_rehearsal` ساخته و دوباره حذف می‌شود) و آزمون با وجود هر نشست دیگری (از هر نقشی، از جمله اتصال Replication) شروع نمی‌شود. پس هیچ جزء همیشه‌روشن پشته (pgAdmin، Exporter، Connection Pooler یا Healthcheckی که اتصالش را نگه می‌دارد) به `retail_dev` یا `retail_standard` وصل نماند و خودکار به دیتابیس تازه‌ای مثل `retail_restore` وصل نشود؛ `pg_isready` کوتاه اشکالی ندارد. موتور `airflow` اگر DagRunی در حال اجرا نباشد خودش DAG را Pause می‌کند و Pause می‌گذارد؛ بعد از آزمون‌ها در صورت نیاز `airflow dags unpause` بزنید. |

### نفر ۴ (API، Mart و تطبیق)

- **`/health`**: مقدار `last_success` را از کوئری بخش ۵ بگیرید: `max(last_success_at)` از `ops.v_last_success` با `WHERE stage = 'reconcile'`. نام کلید JSON همان `last_success` می‌ماند.
- **`scripts/snapshot_kpis.sql`** (دقیقاً همین مسیر، Commit‌شده؛ آزمون‌ها آن را از ریشهٔ ریپو می‌خوانند) مبنای آزمون‌های ۳ و ۶ و Backup است و این شرط‌ها را دارد:
  - فقط `SELECT`، بدون `BEGIN`، `COMMIT`، `ROLLBACK` و فرمان‌های psql (`\…`). psql فایل را در یک تراکنش `REPEATABLE READ READ ONLY` با `PGTZ=UTC` اجرا می‌کند؛ آزمون تراکنشی را که فایل ببندد تشخیص می‌دهد و رد می‌کند.
  - هر کوئری چندردیفی `ORDER BY` روی کلیدی یکتا داشته باشد، وگرنه دو Snapshot برابر ممکن است متفاوت دیده شوند.
  - خروجی قطعی: بدون `now()`، مقدار تصادفی، تجمیع روی `float` (مبلغ‌ها `numeric` یا `bigint`) یا هر چیزی که به زمان اجرا وابسته است.
  - بدون کلید جانشین، شناسهٔ ساخته‌شده با Sequence و زمان بارگذاری یا Refresh، نه در خروجی و نه در `ORDER BY`: سه تلاش ناموفق آزمون قطع مقدارهای Sequence را مصرف می‌کنند و کلیدهای Batchهای بعدی با اجرای سالم فرق می‌کند. استفاده از کلیدها در Join اشکالی ندارد.
  - فقط دادهٔ بارگذاری‌شده (`dwh` و `mart`): نه `raw`، `stg` و `oltp`، که ردیف‌های Batch دوم آن‌ها پیش از خطای تزریقی Commit می‌شوند، و نه جدول‌های `ops` که با هر اجرا عوض می‌شوند.
  - مبلغ‌ها و شمارش‌ها را به تفکیک کانال و Batch بپوشاند (سنجه‌های بخش ۹ قرارداد، با صورت و مخرج نرخ مرجوعی)، تا آزمون‌های ۳ و ۶ واقعاً «مبلغ‌ها و شمارش‌ها» را بسنجند.
  - وقتی فقط Batch اول بارگذاری شده هم اجرا شود (آزمون قطع پیش و بعد از شکست Batch دوم Snapshot می‌گیرد)؛ تقسیم‌ها با `NULLIF`.
  - نام همهٔ جدول‌ها و تابع‌ها با اسکیما، و خروجی مستقل از `search_path`، تنظیم‌های سطح دیتابیس و نام دیتابیس: Backup نسخهٔ بازیابی‌شده را بدون `--create` می‌سازد و آن تنظیم‌ها به آن نمی‌رسند.
  - دست‌کم یک ردیف خروجی؛ خروجی خالی خطا حساب می‌شود.
- **`python -m retail.mart refresh`** دقیقاً بدون آرگومان (DAG و موتور `direct` چیزی مثل `--batch` نمی‌دهند). نتیجه‌اش فقط به محتوای فعلی `dwh` وابسته باشد، تا تکرارش یا اجرای مجدد Batch دوم بعد از Batch سوم Snapshot را عوض نکند. هر Materialized View اسکیماهای پروژه (به‌ویژه `mart`) همیشه پر باشد و هیچ‌کدام `WITH NO DATA` نماند: خواندن آن خطا می‌دهد و آزمون قطع و Backup را متوقف می‌کند.
- **`python -m retail.recon run --batch N`** فقط وقتی کد صفر بدهد که `raw` و `dwh` تا Batch N برابرند. نتیجه برای N با بارگذاری Batchهای بعدی نباید عوض شود: دو طرف را، مرجوعی‌ها هم، با یک ویژگی Batch فیلتر کنید، چون Batch دوم بعد از Batch سوم دوباره تطبیق داده می‌شود (آزمون ۳ و آزمایش مجدد RCA).
- هر دو فرمان قرارداد خروجی بخش پایین را رعایت کنند و به پوشهٔ کاری وابسته نباشند: `sql/40_mart.sql` و `sql/recon/` را نسبت به پوشهٔ کاری باز نکنید.
- **یک `retail.mart` کمینه، زودتر از Mart کامل.** اگر Mart کامل (#22) روز ۶ تا ۷ می‌رسد، تا پایان روز ۵ یک `src/retail/mart/__main__.py` بگذارید که برای `refresh` خلاصهٔ JSON چاپ کند و با کد صفر تمام شود. بدون آن هر `transform` حالت تیمی با `No module named retail.mart.__main__` شکست می‌خورد و نفر ۳ نمی‌تواند Batch دوم و آزمون‌ها را با کد نفرهای ۱ و ۲ اجرا کند. `scripts/snapshot_kpis.sql` هم تا پایان روز ۵ برسد (طبق برنامهٔ ۱۰ روزه‌ای که پیش‌تر در README بود)؛ نفر ۳ آن را دو بار پشت سر هم اجرا می‌کند تا قطعی‌بودن خروجی پیش از آزمون‌ها معلوم شود.

### نفرهای ۱ و ۲ (فرمان‌های مرحله)

- **کد خروج غیرصفر در شکست، و یک تراکنش برای هر مرحله.** آزمون قطع اثرانگشت همهٔ جدول‌های `dwh` و `mart` را قبل و بعد از شکست مقایسه می‌کند؛ هر تغییری که `transform` ناموفق جدا Commit کرده باشد آزمون را ناموفق می‌کند. پس همهٔ نوشتن‌های یک `dwh load` (ابعاد، نسخه‌های SCD2، Factها و هر جدول کمکی یا لاگ در `dwh`) فقط یک بار در پایان Commit شوند: بدون Commit میانی، دستور autocommit یا اتصال دومی که Commit کند.
- **آخرین خط stdout خلاصهٔ JSON** و لاگ‌ها روی stderr. اگر خلاصه فیلد `message` داشته باشد، در `ops.pipeline_run.message` ثبت می‌شود؛ پس `message` شکست باید خودش علت را بگوید. اگر نداشته باشد و فرمان **شکست بخورد**، پنج خط آخر stderr (هر خط حداکثر ۳۰۰ نویسه) ثبت می‌شود؛ برای فرمان موفق چیزی از stderr ثبت نمی‌شود. پس علت شکست را در آخرین خط‌های stderr بنویسید. خلاصه `rows_in`، `rows_valid`، `rows_rejected` و `rows_duplicate` را به‌صورت عدد صحیح نامنفی JSON دارد، با معنایی که تیم برای هر مرحله توافق می‌کند؛ مقدار دیگر یا کلید غایب `NULL` ثبت می‌شود و برای `transform` فقط شمارش‌های `dwh load` می‌ماند. برای هر ردیف لاگ ننویسید: همهٔ خروجی در لاگ Task و شواهد کپی می‌شود.
- **توقف با `SIGTERM`.** وقتی Task از Airflow متوقف می‌شود فرمان شما `SIGTERM` می‌گیرد و ۱۰ ثانیه فرصت دارد تراکنش را Rollback کند و خارج شود؛ بعد از آن با `SIGKILL` کشته می‌شود. (این مهلت را `run_stage` تعیین می‌کند، نه قرارداد؛ اگر کمتر از نیازتان است بگویید.) `SIGKILL` فقط به خود فرمان می‌رسد؛ پس هر زیرپردازه‌ای که می‌سازد (`psql`، Worker) همراهش تمام شود و stdout را باز نگه ندارد.
- **`ingest` در هر تلاش SHA-256 را با Manifest بسنجد**، پیش از باز کردن یا Decompress فایل و حتی برای Batchی که قبلاً بارگذاری شده است (هیچ فایلی رد نشود). اگر فایل اول Decompress شود، بایت خراب‌شدهٔ آزمون RCA خطای `BadGzipFile: CRC check failed` می‌دهد که آزمون علت درست حسابش نمی‌کند. در پیام خطا نام فایل (مثل `pos_batch_02.csv.gz`) همراه یکی از واژه‌های `sha`، `checksum`، `hash` یا `digest` (یا خود هش فایل خراب) بیاید. آزمون RCA همین را در هر سه تلاش جست‌وجو می‌کند.
- **مسیر داده و پوشهٔ کاری.** مسیر فایل‌های Batch و `MANIFEST.json` را در هر اجرا از `retail.common.config.data_dir()` بگیرید و خودتان از متغیرها نسازید. طبق قرارداد این مسیر `DATA_DIR/<DATASET>/` است و در اسکلت فعلی `DATA_ROOT/<dev|standard>/`. RCA نسخهٔ خراب را در پوشهٔ موقتی می‌گذارد و هر دو متغیر را به آن تغییر می‌دهد. Task در پوشهٔ موقت اجرا می‌شود؛ هیچ فایلی (از جمله `sql/`) را نسبت به پوشهٔ کاری باز نکنید.
- **init.** `retail.ingest init` دست‌کم `raw.pos_sales`، `raw.online_sales` و `raw.returns` را، و `retail.dwh init` جدول‌های `dwh.fact_sales` (با ستون `batch_id`) و `dwh.fact_returns` (با ستون `return_batch_id`) را خالی و با `IF NOT EXISTS` بسازند، همه با مالک `retail_etl` (بدون `SET ROLE` یا شیء مخصوص Superuser). `dwh load --batch N` فروش‌ها را با `batch_id = N` و مرجوعی‌ها را با `return_batch_id = N` بنویسد.
- **اجرای مجدد Batch دوم.** `ingest`، `validate` و `dwh load` با `--batch 2` بعد از بارگذاری Batch سوم (آزمون ۳ و آزمایش مجدد RCA) و بعد از شکست `transform` (آزمون قطع) با کد صفر تمام شوند و `raw`، `stg`، `oltp` و `dwh` را مثل قبل بگذارند: همان ردیف‌ها، وضعیت‌ها، مبلغ‌ها و شمارش‌ها، و بدون نسخهٔ SCD2 تازه. مرجوعی‌های Batch سوم به خط‌های فروش Batch دوم ارجاع می‌دهند (بخش ۷ قرارداد)؛ پس حذف و درج دوباره‌ای که خطای FK بدهد یا آن‌ها را با `ON DELETE CASCADE` پاک کند ممنوع است. ردیف‌هایی که خود Batch دوم پیش‌تر Commit کرده تکراری حساب نشوند، و هیچ فرمانی `--batch 2` را به این دلیل که Batch بعدی بارگذاری شده رد نکند. آزمون ۳ فقط Snapshot شاخص‌ها (`dwh` و `mart`) را مقایسه می‌کند؛ ثابت‌ماندن `raw`، `stg` و `oltp` را نفر ۱ با شمارش جدول‌ها پیش و بعد از اجرا نشان دهد.
- **خطای تزریقی آزمون قطع** یک Trigger موقت روی `dwh.fact_sales` است که برای ردیف‌های `batch_id = 2` در لحظهٔ `COMMIT` خطا می‌دهد. `retail.dwh load --batch 2` باید ردیف‌های Fact را با `INSERT`، `UPDATE`، `MERGE` یا `COPY` در همان جدول و با Triggerهای فعال بنویسد (بدون `session_replication_role = replica` یا `DISABLE TRIGGER`)، نه با جابه‌جایی یا تغییر نام جدول، `DROP`/`CREATE` یا `ATTACH PARTITION`. اگر Trigger اجرا نشود، آزمون در گام `failed_batch2` با پیامی که «expected a failed run» دارد ناموفق می‌شود (در هر دو موتور). خطای `COMMIT` را نبلعید: با کد غیرصفر خارج شوید و متن آن («Controlled failure inside the transform transaction») را در `message` خلاصه یا stderr نگه دارید؛ آزمون آن را در هر سه تلاش می‌خواهد. موافقت نفر ۲ با این Trigger موقت روی جدولش در PR ثبت شود.
- **تست‌هایی که به PostgreSQL وصل می‌شوند** دیتابیس موقت خودشان را بسازند و در پایان حذف کنند و اگر سرور در دسترس نیست Skip شوند؛ نه روی `retail_dev` یا `retail_standard`، که آزمون قطع آن‌ها را خالی و بدون نشست دیگر می‌خواهد.
- **خلاصهٔ JSON در شکست هم** (اولویت پایین): `status=FAILED` با `message`ی که علت را می‌گوید، تا `ops.pipeline_run.message` به پنج خط آخر stderr تکیه نکند.
- **فاصله در کلیدهای جانشین `dwh`.** تلاش‌های ناموفق آزمون قطع مقدارهای Sequence را مصرف می‌کنند و کلیدهای بعد از بازیابی با اجرای سالم فرق دارند. این را در سند نفر ۲ بنویسید تا با خطا اشتباه نشود. اختیاری: `UPDATE` فقط وقتی مقدار عوض شده (`IS DISTINCT FROM`)؛ در بررسی اتصال (بخش ۸) اجرای مجدد Batch دوم روی standard ۳۵۳٬۴۴۴ ردیف را در ۲۴٫۳ ثانیه بازنویسی کرد.

### همهٔ تیم

- **فقط `run_stage` در `ops.pipeline_run` می‌نویسد.** فرمان‌های مرحله، API و ابزارهای دیگر ردیف‌های آن را درج، تغییر، حذف یا Truncate نکنند، جز در بازسازی مستند دیتابیس؛ آزمون‌ها تلاش‌ها را از روی `run_id` می‌شمارند و آزمون قطع جدول خالی می‌خواهد.
- **DAGها فقط با اجراکنندهٔ آزمون‌ها.** کسی «Trigger DAG»، `airflow dags trigger` یا `airflow dags test` را روی DAGهای `retail_batch_pipeline_<ds>` اجرا نکند و DAGی را وسط سناریو Unpause نکند؛ اجرای دوباره فقط با `airflow dags backfill` (بخش‌های ۲ و ۶). اجرای دستی روی تاریخ یک Batch جای اجرای درست را می‌گیرد، و Unpause وسط سناریو DagRunهای صف‌شده را بدون محیطی که آن گام می‌دهد اجرا می‌کند.
- **بازهٔ انحصاری برای هر مجموعه.** آزمون قطع، نمایش زمان‌بند و تمرین Retry (هر سه دیتابیس تازه می‌خواهند؛ API متوقف)، Backup (بدون بارگذاری در جریان) و آزمایشگاه CDC (بدون تراکنش باز در کلاستر، پس هم‌زمان با هیچ بارگذاری) در بازه‌ای انجام شوند که فقط اجراکننده با `retail_<ds>` و DAG آن کار می‌کند. بنچمارک نفر ۵ (#6) و EXPLAIN نفر ۴ (#22) هم روی همین دیتابیس‌ها و در بازهٔ خودشان‌اند، و آزمایشگاه CDC در بازه‌ای که روی **هیچ** مجموعه‌ای بارگذاری در جریان نیست. در این بازه کسی دیتابیس را بارگذاری یا آزمون نکند و سرویس‌های Airflow و PostgreSQL را ری‌استارت یا دوباره Build نکند.
- **پیش‌نویس ترتیب بازه‌ها** (پیشنهاد نفر ۳؛ روزها طبق تقویمی که تیم انتخاب کند، بند «زمان تحویل»). اول dev و بعد standard: (۱) نمایش زمان‌بند روی دیتابیس تازه (بخش ۱۴، گام ۴)؛ (۲) ساخت دوبارهٔ دیتابیس خالی، سپس آزمون قطع، اجرای مجدد و RCA؛ (۳) Backup/Restore (فقط dev)؛ (۴) EXPLAIN نفر ۴ و بنچمارک نفر ۵ روی دادهٔ کامل. آزمایشگاه CDC جدا، وقتی هیچ بارگذاری‌ای در جریان نیست. در بازه‌های ۱ و ۲ سرویس API متوقف است.
- **محل اجراهای Linux.** ماشین نفر ۳ اکنون Docker و WSL ندارد. CI (بخش ۸) سناریوها را با فرمان بدلی روی Linux اجرا می‌کند، ولی اجرای آن‌ها با کد تیم به پشتهٔ Compose تیم نیاز دارد. تا پایان روز ۵ یکی از این‌ها را انتخاب و همین‌جا ثبت کنید: (الف) نصب WSL2 و Docker روی ماشین نفر ۳ و اجرای پشته همان‌جا؛ (ب) دسترسی Shell نفر ۳ به میزبان پشتهٔ تیم و اجرا از ریشهٔ ریپو در کانتینر Scheduler؛ (ج) اجرای فرمان‌های بخش ۱۴ به‌دست نفر ۵ با حضور نفر ۳؛ (د) یک VM ابری یا Codespaces با همان Compose.
- **زمان تحویل.** تقویم‌ها با هم نمی‌خوانند. بخش ۱۲ قرارداد (۱۴ روزه) سرویس‌های Airflow و فرمان‌های نفر ۴ را تا روز ۷ و آزمون‌های ۳ و ۶ روی `dev` را تا روز ۸ می‌خواهد. Issueها آزمون‌های dev را روز ۶ (#25)، standard را روز ۸ (#26) و گزارش را روز ۱۰ (#27) می‌گذارند، با CI روز ۵ (#3)، Mart روز ۶ تا ۷ (#22)، `run_pipeline.sh` روز ۷ (#5) و بنچمارک روز ۸ (#6). نمودار وابستگی تیم کار نفر ۴ را روز ۵ تا ۶ و سیم‌کشی و آزمون‌های نفر ۳ را روز ۶ تا ۷ می‌گذارد. تا تیم یکی را انتخاب کند، نیاز نفر ۳ این است: سرویس‌های Airflow نفر ۵، و `retail.mart` کمینه و `scripts/snapshot_kpis.sql` نفر ۴، تا پایان روز ۵.

## ۱۳. متغیرهای محیطی

| متغیر | کاربرد | پیش‌فرض |
| --- | --- | --- |
| `DATASET` | مجموعهٔ فعال برای فرمان‌های دستی؛ در DAG ثابت است | `dev` |
| `DATA_DIR` | ریشهٔ فایل‌های داده (بخش ۶ قرارداد)؛ آزمون RCA آن را موقتاً عوض می‌کند | طبق پیکربندی مشترک |
| `DATA_ROOT` | نامی که اسکلت فعلی `retail.common` به‌جای `DATA_DIR` می‌خواند. تا وقتی اسکلت با قرارداد هم‌شکل نشده، هر دو را روی یک مسیر مطلق بگذارید. RCA هر دو را با هم عوض می‌کند و `retail.ops` اگر `DATA_DIR` تنظیم باشد همان را ترجیح می‌دهد. | `data` (مسیر نسبی) |
| `PGHOST`، `PGPORT`، `PGUSER`، `PGPASSWORD` | اتصال PostgreSQL. `psql`، `pg_dump`، `pg_restore`، `createdb` و `dropdb` (آزمون‌ها، Backup و CDC) فقط همین‌ها را می‌خوانند. `connect()` اسکلت فعلی از این‌ها فقط `PGHOST` و `PGPORT` را می‌خواند. | — (در `connect()` اسکلت: میزبان `postgres` و درگاه `5432`) |
| `RETAIL_ETL_PASSWORD`، `RETAIL_RO_PASSWORD` | رمز نقش‌های `retail_etl` و `retail_ro` در اسکلت فعلی (`.env.example`، `01_init.sh` و `connect()`). `PGPASSWORD` باید همان مقدار `RETAIL_ETL_PASSWORD` را داشته باشد. | — |
| `RETAIL_TRIGGERED_BY` | مقدار `triggered_by`؛ DAG شناسهٔ DagRun را می‌گذارد | `manual` |
| `RETAIL_PROJECT_ROOT` | اگر تنظیم شود، هر Task قبل از اجرا به این پوشه می‌رود | خالی |
| `RETAIL_OPS_MOCK` | مقدار `1` یعنی اجرای فرمان بدلی؛ فقط برای تمرین | `0` |
| `FAIL_AT`، `FAIL_BATCH` | فقط فرمان بدلی: شکست کنترل‌شدهٔ یک مرحله در یک Batch | — ، `2` |
| `RETAIL_OPS_FAIL_ONCE`، `RETAIL_OPS_FAULT_ID` | فقط فرمان بدلی: شکست فقط در اولین تلاش برای یک شناسهٔ خطا. شناسه در `ops.mock_stage_fault` می‌ماند؛ پس با شناسهٔ پیش‌فرض، شکست فقط یک بار تا `mock_stage reset --yes` بعدی رخ می‌دهد. | — ، `manual` |
| `RETAIL_OPS_MOCK_DELAY` | فقط فرمان بدلی: زمان کار شبیه‌سازی‌شده به ثانیه | `0.2` |
| `RETAIL_OPS_MOCK_TX_DELAY` | فقط فرمان بدلی: ثانیه‌هایی که تراکنش مرحله بعد از نوشتن و پیش از Commit باز می‌ماند (بخش ۷.۴) | `0` |
| `RETAIL_MAINTENANCE_DB` | دیتابیسی که `pg_restore --create` آزمون قطع و فرمان بازگشت چاپ‌شده برای حذف و ساخت دوبارهٔ دیتابیس مجموعه به آن وصل می‌شوند. `createdb` و `dropdb` دیتابیس‌های موقت (`retail_<ds>_reset_rehearsal`، `retail_restore`) آن را نمی‌خوانند و اول `postgres` و بعد `template1` را امتحان می‌کنند. | `postgres` |
| `CDC_LAB_TIMEOUT` | سقف زمان هر دستور آزمایشگاه CDC | `120s` |

## ۱۴. راه‌اندازی و پذیرش بعد از ادغام

پیش‌نیازهای محیط در بخش ۱۲ (نفر ۵) و متغیرها در بخش ۱۳ آمده‌اند. همهٔ فرمان‌ها از ریشهٔ ریپو و در کانتینر Scheduler اجرا می‌شوند، یا در سرویس `airflow-cli` با همان پیکربندی.

### راه‌اندازی

1. پکیج پروژه را editable نصب کنید (`pip install -e .`) تا `retail.ops` نصب‌شده با `dags/` یکی باشد. پایان خط LF اسکریپت‌های `.sh` را `.gitattributes` ریشه نگه می‌دارد.
2. `sql/00_common.sql` و فرمان‌های init تیم (`python -m retail.ingest init`، `retail.dwh init` و `retail.mart init`) را با نقش `retail_etl` اجرا کنید، نه با Superuser. دلیل: آزمون قطع و Backup دیتابیس را از Dump بازمی‌گردانند و `pg_restore` مالک هر اسکیما و جدول را دوباره تنظیم می‌کند؛ `retail_etl` این کار را فقط برای اشیای خودش می‌تواند (بخش ۱۲). بعد از ساخته‌شدن نقش `retail_ro`، ویوها را هم با نقش `retail_etl` نصب کنید:

   ```bash
   DATASET=dev python -m retail.ops.views
   DATASET=standard python -m retail.ops.views
   ```

3. تست‌های واحد را اجرا کنید (`pytest` باید در همین Image باشد؛ بخش ۱۲):

   ```bash
   python -m pytest tests/ops
   ```

4. نمایش زمان‌بند: با فعال‌کردن هر DAG، زمان‌بند سه Batch همان مجموعه را به ترتیب اجرا می‌کند. این کار را روی دیتابیس تازه و **پیش از هر Backfill** روی همان DAG انجام دهید، چون زمان‌بند برای تاریخی که DagRun دارد اجرای تازه نمی‌سازد. خروجی `list-runs` را نگه دارید (بخش ۸). اگر روی این DAG قبلاً Backfillی اجرا شده (مثلاً پذیرش پشته در بخش ۱۲)، اول DagRunهایش را پاک کنید: `airflow dags delete` خود DAG را هم از متادیتا برمی‌دارد و `reserialize` آن را در حالت Pause برمی‌گرداند. خروجی `unpause` باید نام DAG را داشته باشد؛ `No paused DAGs were found` با کد صفر یعنی چیزی شروع نشده است (DAG هنوز در متادیتا ثبت نشده، یا از قبل فعال بوده):

   ```bash
   airflow dags delete retail_batch_pipeline_dev --yes    # فقط اگر DagRun دارد
   airflow dags reserialize
   airflow dags unpause retail_batch_pipeline_dev         # خروجی باید retail_batch_pipeline_dev را نام ببرد
   airflow dags list-runs -d retail_batch_pipeline_dev    # تا هر سه success شوند
   DATASET=dev python -m retail.ops.report --require-complete
   ```

5. آزمون قطع دیتابیس **خالی** می‌خواهد و خودش آن را خالی نمی‌کند؛ فرمان‌های init هم با `IF NOT EXISTS` چیزی را پاک نمی‌کنند. پس بعد از گام ۴ DAG را Pause کنید، دیتابیس همان مجموعه را حذف کنید و با همان روال init نفر ۵ و مالک `retail_etl` دوباره بسازید، و گام ۲ را برای آن تکرار کنید. DagRunهای گام ۴ می‌مانند و Backfillهای آزمون همان‌ها را دوباره به کار می‌گیرند. نمونه برای `dev`، وقتی سرویس API متوقف است:

   ```bash
   airflow dags pause retail_batch_pipeline_dev
   dropdb retail_dev
   createdb -O retail_etl -T template0 retail_dev
   ```

از «Trigger DAG» و `airflow dags test` استفاده نکنید (بخش ۲). اجرای دوبارهٔ یک Batch و بازیابی بعد از شکست در بخش‌های ۲ و ۶ آمده است.

### پذیرش

برای هر مجموعه به همین ترتیب:

```bash
export DATASET=dev                         # سپس standard
bash scripts/test_interrupt_backfill.sh    # دیتابیس خالیِ گام ۵ را لازم دارد
bash scripts/test_rerun_batch2.sh
python -m retail.ops.acceptance rca
bash scripts/backup_restore.sh             # فقط retail_dev
bash cdc_lab/run_lab.sh "docs/evidence/cdc/$DATASET"    # روی retail_lab؛ پایین را ببینید
```

آزمایشگاه CDC به مجموعه وابسته نیست و همیشه روی `retail_lab` اجرا می‌شود، ولی بند ۱۱ قرارداد آزمون‌های ۳، ۶ و ۷ را روی هر دو مجموعه می‌خواهد. پس آن را در بازهٔ هر مجموعه یک بار با پوشهٔ شواهد جدا اجرا کنید (فرمان بالا)، یا توافق تیم را که یک اجرا کافی است در PR ثبت کنید و آن را بدون آرگومان اجرا کنید (شواهد در `docs/evidence/cdc/`).

پیش‌نیاز هر گام در بخش ۷.۲ است. سناریوها اگر DagRunی در حال اجرا نباشد DAG را Pause می‌کنند و Pause می‌گذارند. شواهد سه سناریو در `docs/evidence/<موضوع>/airflow-team/<dataset>/` نوشته می‌شوند و خط اول `result.txt` هر پوشه `result=PASSED` یا `result=FAILED` است (`result=RUNNING` یعنی اجرا تمام نشده یا پردازه‌اش کشته شده است). Backup/Restore نتیجه را در خط اول `docs/evidence/backup/team/summary.txt` می‌نویسد. آزمایشگاه CDC فقط بعد از موفقیت `summary.txt` را در پوشهٔ شواهدش می‌نویسد (با فرمان بالا `docs/evidence/cdc/<dataset>/summary.txt`، بدون آرگومان `docs/evidence/cdc/summary.txt`) و خط آخر آن `result=PASSED` است. `captured_at_utc` همان فایل باید از همین اجرا باشد: `docs/evidence/cdc/summary.txt` Commit‌شده از اجرای ۲۰۲۶‑۱۲‑۰۷ روی Windows است و همیشه `result=PASSED` دارد، و اجرای ناموفق چیزی نمی‌نویسد. اگر آزمون قطع وسط کار متوقف شود، کاری که برای اپراتور می‌ماند (بازگرداندن دیتابیس خالی، حذف Trigger آزمون، DagRunهای نیمه‌کاره) در پیام و در `result.txt` همان پوشه می‌آید؛ روال پاک‌سازی در بخش ۷.۳ است.

بعد از پذیرش، شواهد را با یک PR به ریپو اضافه کنید و جدول بخش ۸ را به‌روز کنید. پیش از آماده‌شدن فرمان‌های تیم، همین سناریوها با `--mock` تمرین می‌شوند (بخش ۷.۴). CI همین کار را برای هر تغییری انجام می‌دهد که یکی از مسیرهای فهرست‌شده در بخش ۸ را عوض کند.

## ۱۵. روال دفاع

روز دفاع چیز تازه‌ای ساخته نمی‌شود؛ همان فرمان‌های پذیرش زنده اجرا می‌شوند و بقیه مرور شواهد است.

1. **پیش از جلسه.** پذیرش بخش ۱۴ برای هر دو مجموعه انجام و شواهدش Commit شده باشد (از جمله `healthy_kpis.txt` و `recovered_kpis.txt` آزمون قطع) و جدول نتیجه‌های بخش ۸ پر باشد. یک ضبط صفحه از اجرای موفق آزمون قطع هم آماده باشد، برای وقتی که اجرای زنده ممکن نیست. سرویس API و هر نشست دیگری به `retail_dev` بسته باشد.
2. **مسیر اصلی، زنده روی dev.** دیتابیس خالی (بخش ۱۴، گام ۵)، سپس `DATASET=dev bash scripts/test_interrupt_backfill.sh --evidence /tmp/defense_backfill_dev`. پوشهٔ جدا شواهد Commit‌شده را بازنویسی نمی‌کند. این آزمون شکست داخل تراکنش، Rollback، رد شدن Batch سوم و بازیابی را یکجا نشان می‌دهد (بخش ۷.۳). با موتور پیش‌فرض `airflow` چند دقیقه طول می‌کشد: فقط انتظار Retryها دو دقیقه است (سه تلاش `transform` و سه رد `ingest`، هر کدام با دو فاصلهٔ ۳۰ ثانیه‌ای) و هر Task پردازهٔ Airflow خودش را راه می‌اندازد. زمانش را در تمرین پیش از جلسه بگیرید؛ ۳۷ ثانیهٔ بخش ۸ با موتور `direct` بود که منتظر Retry نمی‌ماند. `result.txt` و `recovery.diff` (خالی یعنی برابر) را نشان دهید.
3. **توقف دستی (اختیاری)، روی standard.** `transform` Batch دوم standard آن‌قدر طول می‌کشد که بتوان دستی متوقفش کرد؛ dev برای این کار زیادی سریع است. DAG در حالت Pause باشد و هیچ اجرایی در جریان نباشد. Backfill کل بازه را با `--reset-dagruns` شروع کنید؛ بدون آن هیچ Taskی اجرا نمی‌شود، چون همه در پذیرش موفق شده‌اند:

   ```bash
   airflow dags backfill retail_batch_pipeline_standard \
     --start-date 2025-01-01T00:00:00+00:00 --end-date 2025-02-10T00:00:00+00:00 \
     --reset-dagruns --yes
   ```

   وقتی `transform` Batch دوم در حال اجراست، در UI روی همین Task ‏Mark Failed بزنید. Airflow فرمان را با `SIGTERM` متوقف می‌کند، `run_stage` تلاش را `FAILED` با `Interrupted by signal 15` ثبت می‌کند و Retry انجام نمی‌شود، چون وضعیت Task از بیرون تعیین شده است. `reconcile` به `upstream_failed` می‌رود، DagRun دوم `failed` می‌شود و Backfill با `BackfillUnfinished`، کد خروج ۱ و یک Traceback تمام می‌شود؛ این انتظار می‌رود. Batch سوم اصلاً شروع نمی‌شود: DagRun سوم به‌خاطر `max_active_runs=1` در صف (`queued`) می‌ماند و چون DAG ‏Pause است، زمان‌بند هم آن را برنمی‌دارد. `DATASET=standard python -m retail.ops.report --require-complete` باید با `INCOMPLETE: batch 2 transform=FAILED` و کد ۱ تمام شود؛ ردیف‌های Batch سوم هنوز تلاش‌های موفق پذیرش‌اند. رد شدن Batch سوم در دروازه را آزمون گام ۲ نشان داده است (`blocked_ingest_attempts.tsv`). بعد روال بخش ۶ (گام‌های ۱ تا ۵) و در پایان دوباره `report --require-complete` که این بار باید کد صفر بدهد.

   `kill -TERM` به پردازهٔ `run_stage` همین Task هم تلاش را `FAILED` با `Interrupted by signal 15` ثبت می‌کند، ولی Airflow تلاش اول و دوم را ۳۰ ثانیه بعد تکرار می‌کند و فقط تلاش سوم Task را تمام می‌کند. `SIGTERM` به خود فرمان مرحله (فرزند `run_stage`) با `Command was killed by signal 15` ثبت می‌شود، یا با کد خروج خود فرمان اگر سیگنال را خودش مدیریت کند.
4. **وضعیت.** `DATASET=<ds> python -m retail.ops.report` (بخش ۵) و `airflow dags list-runs -d retail_batch_pipeline_<ds>`.
5. **CDC.** اجرای زندهٔ `bash cdc_lab/run_lab.sh /tmp/defense_cdc` (چند ثانیه؛ بخش ۹)، یا مرور `summary.txt` و `logical_decoding.log` شواهد آن، و جدول مقایسهٔ بخش ۹.
6. **اجرای مجدد، RCA و Backup/Restore.** شواهد بخش ۷.۵، [RCA.md](evidence/rca/RCA.md) و بخش ۱۱.
