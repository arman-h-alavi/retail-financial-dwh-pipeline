# GitHub Actions CI Evidence (`.github/workflows/ci.yml`)

- **GREEN Run (main — PR #38 merged):**
  - Run ID: `49179536892`
  - Conclusion: `success`
  - URL: https://github.com/arman-h-alavi/retail-financial-dwh-pipeline/actions/runs/49179536892
  - Jobs verified: `hygiene`, `lint` (`ruff`), `pytest`, `pipeline-dev` (full 3-batch run on `dev`), `docker build`.

- **RED Run (PR failure caught by CI before merge):**
  - Run ID: `48892471939`
  - Branch: `feat/p4-recon-api`
  - Conclusion: `failure`
  - URL: https://github.com/arman-h-alavi/retail-financial-dwh-pipeline/actions/runs/48892471939
