# زیرساخت، CI، Kubernetes، Linux/شبکه و بنچمارک (نفر ۵)

## ۱. معماری اجرا

```mermaid
flowchart LR
  data[(data/dev, data/standard<br/>فقط‌خواندنی)] --> etl[etl / test<br/>python:3.11-slim]
  etl --> pg[(postgres:16.6<br/>wal_level=logical)]
  api[api :8000] --> pg
  sched[airflow-scheduler] --> pg
  web[airflow-webserver :8080] --> pg
  sched -. اجرای Taskها .-> etl2[retail.* در Image Airflow]
```

- یک دیتابیس برای هر مجموعه: `retail_dev`، `retail_standard`، `retail_fixture`، `retail_lab` و `airflow`؛ dev و standard هرگز مخلوط نمی‌شوند (`DATASET`).
- نقش‌ها: `retail_etl` (نوشتن، `CREATEDB`، `REPLICATION`) و `retail_ro` (فقط خواندن، برای API).
- همهٔ Imageها با Tag ثابت (`postgres:16.6`، `python:3.11.11-slim`، `apache/airflow:2.10.5-python3.11`)؛ هیچ `latest`.
- **انحراف آگاهانه از شرح وظایف:** Image ایرفلو پروژه را نصب نمی‌کند؛ ریپو در `/opt/airflow/repo` Mount می‌شود (`PYTHONPATH`). دلیل: `dags/` و `retail.ops` همیشه با ریپو یکی می‌مانند و بعد از هر Merge نیازی به Build نیست. هزینه: فایل `.env` هم داخل کانتینر دیده می‌شود، پس کانتینر و لاگ‌هایش نباید به اشتراک گذاشته شوند.
- init دیتابیس فقط یک بار، روی Volume خالی، با `docker/initdb/01_init.sh` اجرا می‌شود (برای ساخت دوبارهٔ یک مجموعه: `scripts/reset_db.sh`).

## ۲. پورت و DNS

| سرویس | نام DNS در شبکهٔ Compose | پورت داخلی | روی میزبان | آدرس |
|---|---|---|---|---|
| postgres | `postgres` | 5432 | بله | `127.0.0.1:5432` |
| etl / test (یک‌بارمصرف) | `etl` / `test` | — | نه | — |
| api | `api` | 8000 | بله | `127.0.0.1:8000` |
| airflow-webserver | `airflow-webserver` | 8080 | بله | `127.0.0.1:8080` |
| airflow-scheduler | `airflow-scheduler` | 8974 (فقط healthcheck) | نه | — |
| airflow-cli | — | — | نه | — |
| Kubernetes: API | Service `api` در `retail-dwh` | 8000 | NodePort | `30080` |

هیچ پورتی روی `0.0.0.0` منتشر نمی‌شود. شاهد: `make ports` ← `docs/evidence/linux/ports.txt` (خروجی `docker compose ps`، `ss -ltnp` و یک تست اتصال به آدرس LAN که باید رد شود).

## ۳. اجرا

| کار | فرمان |
|---|---|
| بالا آوردن Postgres | `make up` |
| اجرای کل مسیر (init، Batch ۱ تا ۳، تطبیق، بررسی کامل‌بودن) | `make run DATASET=dev` |
| اجرای همان مسیر داخل کانتینر `etl` | `make run-docker DATASET=dev` (نیازمند آنکه `docker/Dockerfile` پوشه‌های `scripts/` و `tools/` را داخل Image کپی کند) |
| تست در Image | `make test-docker` |
| Airflow | `make airflow-up` |
| بررسی Git (فایل بزرگ، داده، `.env`، Secret) | `make hygiene` |

`scripts/run_pipeline.sh` هر مرحله را با همان آرگومان‌های DAG از راه `retail.ops.run_stage` اجرا می‌کند (پس هر تلاش در `ops.pipeline_run` ثبت می‌شود)، روی اولین خطا می‌ایستد و در پایان **از خود دیتابیس** می‌پرسد که هر ۱۲ مرحله `SUCCESS` است (`report --require-complete --since`).

کدهای خروج: `0` موفق؛ `2` ورودی نامعتبر؛ `10` پیش‌نیاز نیست؛ `11` دیتابیس در دسترس نیست؛ `12` Checksum داده نمی‌خواند؛ `13` init شکست خورد؛ `21`/`22`/`23`/`24` شکست `ingest`/`validate`/`transform`/`reconcile`؛ `25` مرحله مسدود شد؛ `30` دیتابیس کامل‌بودن را تأیید نکرد؛ `130`/`143` توقف.

## ۴. Git و CI

`.github/workflows/ci.yml`:

| Job | چه می‌کند |
|---|---|
| `test` | بررسی Git (`scripts/check_repo_hygiene.sh`)، `ruff`، ساخت دادهٔ dev با `tools/generate.py retail --rows 10000 --seed 42`، Postgres 16.6، همان `01_init.sh`، `pytest`، `docker build` |
| `pipeline-dev` | همان Postgres و دادهٔ dev، سپس `scripts/run_pipeline.sh` با فرمان‌های واقعی تیم |
| `airflow-image` | ساخت `docker/Dockerfile.airflow` و بررسی نسخهٔ Airflow، `pg_dump` 16 و import بسته |

- داده در Git نیست؛ مولد قطعی است (`--seed 42`).
- `p3-ops.yml` (نفر ۳) جدا می‌ماند و فقط مسیرهای خودش را می‌پاید.
- حفاظت `main` (تنظیم GitHub): Settings ← Branches ← Add rule برای `main` ← Require a pull request و Require status checks (`test`، `pipeline-dev`، `airflow-image`).
- شاهد: لینک/اسکرین‌شات یک اجرای سبز و یک اجرای قرمز در `docs/evidence/ci/`.

## ۵. Kubernetes (kind)

Manifestها در `k8s/` هستند (Postgres با StatefulSet و PVC، API با Probe روی `/health`؛ Secret فقط به‌صورت `.example`).
`make k8s` خوشه را می‌سازد، Imageها را با `kind load` بارگذاری می‌کند و `get pods`، `describe` و لاگ را در `docs/evidence/k8s/` می‌ریزد. اگر Docker Hub از شبکه بسته است، راه Mirror در `k8s/README.md` آمده است.

## ۶. Linux و شبکه: یک خطای اتصال و یک خطای Permission

`make linux-error` (`scripts/linux_error_demo.sh`) این‌ها را اجرا و ذخیره می‌کند:

1. **نشانه:** کانتینر `etl` با `PGHOST=localhost` وصل نمی‌شود.
2. **تشخیص:** `localhost` در کانتینر خود کانتینر است؛ نام `postgres` resolve می‌شود و پورت 5432 روی آن باز است؛ `pg_isready` سمت سرور سالم است.
3. **رفع:** `PGHOST=postgres` (نام سرویس Compose).
4. **Permission:** `retail_ro` می‌خواند ولی `INSERT` را رد می‌کند (`InsufficientPrivilege`).

سناریوی RCA نفر ۳ (Checksum خراب) از این جداست.

## ۷. بنچمارک

`make bench` ← `bench/run_benchmark.sh`:

- هر اجرا از دیتابیس خالی (`scripts/reset_db.sh`) تا تطبیق، در کانتینر `etl` با منابع ثابت (`cpus`/`mem_limit` در Compose).
- dev و standard هر کدام ۳ بار (`BENCH_REPS`)؛ گزارش: **میانه (کمینه تا بیشینه)**.
- ثبت: زمان کل، زمان هر مرحله (اولین تلاش موفق هر Batch در `ops.pipeline_run`)، نرخ (ردیف بر ثانیه)، CPU و حافظهٔ اوج (`docker stats` هر ۲ ثانیه)، `pg_database_size` و حجم Volume.
- **روش اندازه‌گیری CPU و حافظه:** در هر نمونه (tick) مصرف کانتینرهای `postgres` و `etl` **جمع** زده می‌شود؛ «حافظهٔ اوج» = بیشینهٔ این مجموع روی همهٔ نمونه‌ها (نه بیشینهٔ یک کانتینر) و «CPU» = میانگین مجموع درصدها (۱۰۰ = یک هستهٔ کامل). کانتینر در حال اجرا نبودن = ۰. نمونه‌برداری هر ~۲ ثانیه است، پس قله‌های کوتاه‌تر از آن ممکن است دیده نشوند؛ این محدودیت را در گزارش بنویسید.
- **یک مقایسهٔ تک‌متغیره** (`BENCH_COMPARE_DS=standard`): `work_mem` برابر 64MB در برابر پیش‌فرض، با همان داده، seed و منابع (از راه `PGOPTIONS`).
- مشخصات ماشین و نسخه‌ها در `docs/evidence/bench/environment.txt`.
- روش: فقط یک بنچمارک هم‌زمان؛ Airflow و آزمایشگاه CDC خاموش؛ `ANALYZE` لازم نیست چون هر اجرا از صفر شروع می‌شود. زمان کل شامل راه‌اندازی کانتینر `etl` است.

### نتیجه‌گیری (بر اساس خروجی واقعی `make bench`)

**مشخصات اجرا:** `Linux 7.0.0-44-generic`، ۸ هسته میزبان، ۱۵٫۷ GiB رم، Docker `29.10.1` / Compose `v5.8.1`، `postgres:16.6`، `seed=42` (`dev=10,000` و `standard=1,000,000` ردیف فروش)، منابع ثابت Compose: Postgres ۲ هسته / ۲ GiB و `etl` ۲ هسته / ۲ GiB (`docs/evidence/bench/environment.txt`).

| مجموعه | زمان کل — میانه (کمینه–بیشینه) | ردیف/ثانیه | حافظهٔ اوج (MiB) | میانگین CPU (%) | حجم دیتابیس (MiB) |
|---|---|---|---|---|---|
| `dev` (baseline، ۳ تکرار) | `16.1s` (`16.1–19.0`) | `658` (`557–658`) | `144` (`137–151`) | `97` (`79–104`) | `23.7` |
| `standard` (baseline، ۳ تکرار) | `311.7s` (`292.1–313.6`) | `3,391` (`3,370–3,618`) | `474` (`466–480`) | `109` (`109–116`) | `1,144.2` |
| `standard` + `work_mem=64MB` (۳ تکرار) | `320.2s` (`279.9–321.1`) | `3,301` (`3,292–3,776`) | `594` (`585–596`) | `110` (`110–115`) | `1,138.7` |

**تحلیل نتایج (پاسخ به ۴ پرسش کلیدی):**
1. **پرهزینه‌ترین مرحله:** در `standard` (میانهٔ `raw.csv`)، مرحلهٔ `transform` با `150.7s` (~۴۸٪ زمان کل) بیشترین سهم را دارد و پس از آن `reconcile` با `104.3s` (~۳۳٪)، `validate` با `42.2s` (~۱۴٪) و `ingest` با `6.7s` (~۲٪) قرار می‌گیرند. دلیل سهم بالای `transform` اجرای اتصال زمانی SCD نوع ۲، Upsert یک میلیون ردیف `fact_sales` و `fact_returns` و بازسازی `mart.*` است؛ همچنین `reconcile` هر دو لایهٔ `raw.*` و `dwh.*` را به‌صورت مستقل اسکن می‌کند.
2. **مقیاس‌پذیری با رشد ۱۰۰ برابری داده:** با افزایش ۱۰۰ برابری حجم داده از `dev` به `standard`، زمان کل تنها **۱۹٫۴ برابر** شد (`16.1s` به `311.7s`) و نرخ پردازش **۵٫۱۵ برابر** افزایش یافت (`658` به `3,391` ردیف/ثانیه). دلیل این رفتار زیرخطی آن است که سربار ثابت راه‌اندازی کانتینر `etl` و `init` در `dev` نیمی از زمان اجرا را می‌گیرد اما در مقیاس `standard` سرشکن می‌شود.
3. **اثر تغییر تک‌متغیره (`work_mem=64MB` در برابر پیش‌فرض `4MB`):** اختلاف میانهٔ دو پیکربندی (`+8.5s`؛ `320.2s` در برابر `311.7s`) از بازهٔ نوسان تکرارها (`279.9–321.1s`، بازهٔ `41.2s`) بسیار کوچک‌تر است؛ بنابراین **تغییر معنادار نبود**، در حالی که حافظهٔ اوج `+120 MiB` افزایش یافت (`474` به `594 MiB`). این نتیجه نشان می‌دهد گلوگاه اصلی در این مقیاس نوشتن دیسک/WAL است نه سرریز Sort/Hash در حافظه.
4. **محدودیت‌های روش اندازه‌گیری:** نمونه‌برداری `docker stats` هر ۲ ثانیه انجام می‌شود و ممکن است قله‌های کوتاه‌تر از ۲ ثانیه ثبت نشوند؛ همچنین زمان کل شامل راه‌اندازی کانتینر `etl` است.

## ۸. محدودیت‌ها

- مقایسهٔ فرمت `CSV.gz` در برابر `Parquet` پیاده‌سازی نشد (نیاز به تغییر `retail.ingest`)؛ به‌جای آن مقایسهٔ تک‌متغیرهٔ `work_mem=64MB` روی همان داده و زیرساخت ثابت انجام و ثبت شد.
- مقایسهٔ Spark (بخش امتیازی) خارج از محدودهٔ این تحویل بود.
- تمامی شواهد اجرایی CI، Kubernetes (`kind`)، Linux و بنچمارک در پوشه‌های متناظر زیر `docs/evidence/` ذخیره شده‌اند.
