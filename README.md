# Retail Financial DWH

## Quick start (5 min)
```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt && pip install -e .
cp .env.example .env      # set passwords
make up                   # Postgres (127.0.0.1:5432), DBs + roles + schemas
make test
```
- Put data in `data/dev` and `data/standard` (never committed).
- Never mix dev and standard: choose with `DATASET=dev|standard`.
- Postgres is bound to 127.0.0.1 only. Image tags are pinned; no `latest`.

> `sql/00_common.sql` follows contract section 7.5. `ops.v_*` views belong to Person 3.
