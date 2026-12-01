# DS 6021 Final Project - Film Release, Festivals and Box Office

Lightweight, reproducible repo for three questions:

1. Can we predict whether a **festival film** gets a **US theatrical release**?
2. How much **incremental predictive value** do festival features add when forecasting **domestic box office**?
3. Can **unsupervised learning** find distinct **release strategies**, and do their commercial outcomes differ?

## Data (not in this repo)

Data comes from the read-only `comp_ml_project` snapshot (assembled 2026-11-04, 378,654 films, keyed on `tmdb_id`). It is
restricted: **never commit it** (`.gitignore` blocks `data/`, `*.csv`, `*.db`).
Point the repo at your local copy with either:

```bash
ln -s /path/to/comp_ml_project/data/csv data/csv     # default location, or
export FILM_DATA_DIR=/path/to/comp_ml_project/data/csv
```

Tables used: `films`, `film_summary`, `festival_appearances`, `box_office_summary`, `ratings`, `awards`, `weekly_domestic`.
Not used: `windows.csv` (truncated in our copy), `imdb.db` / crosswalk (empty stubs).

## Setup

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python -m ipykernel install --user --name python3
python -m pytest -q tests                       # synthetic-data smoke tests
for n in 01_eda 02_rq1_festival_us_release 03_rq2_box_office_festival_value 04_rq3_release_strategy_clustering; do
  jupyter nbconvert --to notebook --execute --inplace --ExecutePreprocessor.timeout=3000 notebooks/$n.ipynb
done                                            # ~2-4 min each on a laptop; CatBoost is optional (cells skip if missing)
```

## Layout

| Path | Purpose |
|---|---|
| `src/prep.py` | shared loading, date cleaning, as-of festival features, eligibility constants |
| `src/datasets.py` | `build_rq1/2/3()`: eligibility rules, as-of features, sample-size funnels (one place for all three notebooks) |
| `src/modeling.py` | chronological split, train-only preprocessing pipeline, metrics, paired bootstrap |
| `notebooks/01_eda.ipynb` | executed EDA (quality, missingness, joins, distributions, time, selection bias, samples, leakage) |
| `notebooks/02_rq1_festival_us_release.ipynb` | RQ1: logistic, KNN, tree, random forest (+ CatBoost) |
| `notebooks/03_rq2_box_office_festival_value.ipynb` | RQ2: linear, Ridge, Lasso, random forest (+ CatBoost); nested metadata vs +festival models |
| `notebooks/04_rq3_release_strategy_clustering.ipynb` | RQ3: PCA + K-means release strategies, held-out outcomes |
| `tools/build_*.py` | regenerate each notebook from plain-text cell source (then re-execute) |
| `tests/test_prep.py` | synthetic tests, no restricted data |
| `docs/LEAKAGE_AND_DESIGN.md` | leakage review, targets, features, eligibility, sample sizes |
| `docs/AI_DISCLOSURE.md` | AI-use and validation log for course disclosure |
| `AGENTS.md` | rules for AI coding agents working in this repo |

## Results at a glance (executed notebooks; chronological test sets)

| | RQ1: US release in 12 months | RQ2: domestic gross | RQ3: release strategies |
|---|---|---|---|
| Sample | **31,326** festival films (first festival 2000 to Nov-2024); test = 2021+ (12,815; 15.2% positive) | **11,151** US releases 2000-24 with a BOM domestic gross; test = 2021-24 (1,651) | **47,007** US releases 2000-24 (core); 4,452 with an observed digital window |
| Main result | all models beat the prevalence baseline (PR-AUC 0.15): logistic 0.853 / 0.544, random forest 0.854 / 0.555, KNN 0.844 / 0.525, tree 0.839 / 0.509 (ROC-AUC / PR-AUC); CatBoost 0.859 / 0.571 | festival features reduce RMSE for every model (random forest 2.04 -> 1.96, R2 0.56 -> 0.60; CIs exclude 0) but the gain vanishes once release scale is known | 5 stable strategy clusters (US-only; late US arrival; small US-first; festival-first then US-only; wide international); median domestic gross ~$49k-$98k for three of them, ~$1.1M for small US-first releases, ~$32M for wide international |
| Festival value | +0.027 ROC-AUC / +0.057 PR-AUC over metadata-only logistic (CIs exclude 0) | modest (R2 +0.015 to +0.053), concentrated in films with a top-5 festival | outcomes differ strongly across clusters (epsilon^2 0.45), mostly through release scale |
| Biggest caveat | base rate drifts 30% -> 14%; "no US release" = not recorded | sample conditional on a reported gross; festival works mostly via scale | BOM coverage differs by cluster (9% vs 92%) |

Details, leakage review and eligibility rules: `docs/LEAKAGE_AND_DESIGN.md`. Each notebook ends with an interpretation and caveats section.

## Rules of the road

- Original `comp_ml_project` repo is never modified; this repo only reads from it.
- Time-based train/test splits; features computed *as of* a cutoff (`prep.festival_features(asof=...)`).
- See `AGENTS.md` and `docs/AI_DISCLOSURE.md` before using AI tools.
