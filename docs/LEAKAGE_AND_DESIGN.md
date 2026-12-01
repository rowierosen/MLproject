# Leakage review and modelling design

Numbers come from `notebooks/01_eda.ipynb` (snapshot 2026-11-04). Re-run the notebook if the data changes.

> **Status.** Sections below were first written from the EDA with a 730-day RQ1 horizon. The final modelling notebooks (02-04) use the
> **12-month (365-day)** horizon requested for RQ1 and slightly different samples; see "Final design in notebooks 02-04" at the end for the numbers actually used.

## Shared decisions
- Grain: one row per film (`tmdb_id`, `status == Released`, `title_type == movie`).
- Time-based split (suggested: train index/release year <= 2018, validate 2019-2021, test 2022-2024; 2020 as a sensitivity check).
- Dates: `prep.to_date` drops unparseable and <1900 values. Dates after the snapshot are scheduled, not observed.

## Leakage findings

| Source | Finding | Action |
|---|---|---|
| `film_summary.n_entries`, `n_countries`, `n_festivals`, `earliest_any` | Built from all release entries, including the US release that defines the RQ1 label. Spearman with the RQ1 label: `n_entries` 0.50, `n_countries` 0.46, versus 0.39 for `n_major_festivals` as-of cutoff | Exclude |
| `imdb_votes`, `vote_count`, `popularity` | Post-release attention at the 2026 snapshot. RQ1 label correlation 0.55 / 0.51 / 0.39; RQ2 correlation with log gross about 0.71-0.78 | Exclude |
| `revenue_tmdb` | The outcome itself (RQ2 Spearman 0.90) | Exclude |
| BOM `domestic_opening_usd` / `widest_release` / `opening_theaters` | RQ2 Spearman 0.94 / 0.93 / 0.79 with log gross | Exclude from baseline; optional separate "distribution known" tier |
| Festival appearances after the cutoff | 25.5% of festival rows of US-released films are dated after the US theatrical date | Use `festival_features(asof=cutoff)` |
| Festival date vs US theatrical date | 14.4% of films with both have US theatrical *before* the first festival; 750 RQ1 positives have US theatrical within 0-7 days of the festival date (possible US festival screening recorded as theatrical) | Drop pre-festival releases; run sensitivity excluding 0-7 day cases |
| Distributors, ratings, awards | Post-release or imply a US release | Exclude |
| RQ3 outcomes (gross, opening) | Clustering on them would make "outcomes differ" circular | Hold out, compare post hoc |
| BOM `status == none` rows | Blank `tmdb_id` (101,651 rows), so "no BOM page" cannot be tied to a film | Treat missing gross as unobserved, never as 0 |

## RQ1 - US theatrical release for festival films
- **Eligibility:** film has a valid festival date; first festival date in [2000-01-01, snapshot - 730 d]; `status == Released`; not already in US theatres before first festival; runtime and genres present.
- **Sample:** 39,317 festival films -> 29,193 in date window -> 28,052 after dropping 1,141 pre-festival US releases -> **27,242** final. Positive rate **28.0%** (7,628 / 19,614).
- **Target:** US theatrical date within 730 days after first festival date.
- **Features:** runtime, genres, original language, origin country (incl. US flag), first-festival year; festival count, distinct festivals, major-festival flag, best match score computed through first festival + 90 days.
- **Bias:** US-release rate falls from about 43% (2013) to about 20% (2019+) partly because later cohorts are less documented; major-festival films reach US theatres 51.7% vs 14.7% for non-major.

## RQ2 - incremental value of festival information for domestic box office
- **Eligibility:** BOM page with `domestic_usd > 0`; US theatrical 2000-2024; BOM and summary US dates within 30 days; runtime and genres present.
- **Sample:** 52,255 BOM pages -> 14,984 with domestic gross -> 13,034 in 2000-24 -> 11,151 date-consistent -> **11,132**. 4,316 have a festival before US release (3,366 with a major one). Budget is available for only 2,599, so it is not used.
- **Target:** `log1p(domestic_usd)` (median $360k, 95th percentile $101M).
- **Design:** nested models on identical rows - M0 metadata (year, runtime, genres, language/country, MPAA); M1 = M0 + as-of festival features; optional M2 = M1 + opening theaters / widest release. Report out-of-time deltas with bootstrap CIs.
- **Caveats:** festival films have a *lower* median gross ($217k vs $846k) and fewer theatres (36 vs 142 median widest release), so raw correlation is negative; the incremental value must be measured conditional on metadata. Gross coverage rises from 1% (lowest IMDb-vote quintile) to 77% (highest), so results apply to BOM-reported releases.

## RQ3 - release strategies (clustering)
- **Eligibility:** US-released 2000-2024 (47,183). Core complete-case set (lag from earliest known release to US theatrical, opening theaters, widest release): **12,271**. With US digital lag: 1,795. With festival-to-US lag: 1,071 (festival films).
- **Features:** `lag_any_to_us`, `lag_us_to_digital`, log opening theaters, log widest release, festival-first indicator and `lag_fest_to_us` where present. Median `lag_any_to_us` is 0 (most films debut in the US), so use an indicator plus log lag.
- **Hold out:** domestic gross, opening gross, per-theatre average, ratings.
- **Caveats:** the clustering sample equals the BOM-reported subset; 176 films have US theatrical before the earliest date recorded anywhere (data errors); 320 of 5,578 digital dates precede the theatrical date.

## Known data limits
- `windows.csv` is truncated in our copy, so per-country windows and limited-to-wide gaps are unavailable.
- Festival coverage depends on how TMDb contributors annotated releases.

## Final design in notebooks 02-04 (what was actually run)

Eligibility and features live in `src/datasets.py`; every notebook prints its own sample funnel.

| | RQ1 (`02_...`) | RQ2 (`03_...`) | RQ3 (`04_...`) |
|---|---|---|---|
| Sample | festival films with first festival in [2000-01-01, snapshot - 365 d], not in US theatres before prediction time: **31,326** | BOM page, domestic gross > 0, US theatrical 2000-2024, TMDb/BOM dates within 30 d: **11,151** | US theatrical 2000-2024, reach computable, drop impossible date order: **47,007**; window subset **4,452** |
| Prediction time | first festival date (supplement: +90 d) | day before US release | n/a (unsupervised) |
| Target | US theatrical date recorded within 365 d of first festival | `log1p(domestic_usd)` | none; outcomes held out |
| Split | train <= 2018 / val 2019-20 / test 2021+ (by first-festival year) | train <= 2017 / val 2018-20 / test 2021-24 (by release year) | none |
| Preprocessing | in-pipeline: median impute + missing indicator, `missing` category, rare levels pooled, genre vocabulary from training rows | same | standardise + PCA fit on the clustering sample, no outcome ever enters |
| Missing data | no zero-filling; `y = 0` means "no US release recorded" (see notebook) | `any_festival = 0` = none recorded; lag / score stay NaN | digital window never imputed; separate window-observed clustering |

Additional leakage decisions made while building the notebooks:
- `src/datasets._spine()` **drops** `n_countries`, `n_entries`, `n_festivals` and the whole-record `first_festival_*` columns from `film_summary`, so they cannot be used by accident; festival features are rebuilt as-of the prediction time.
- RQ1 uses festival appearances dated **on or before** the prediction time; RQ2 strictly **before** the US release. Both are re-derived from the raw festival table for 300 sampled films inside the notebooks (assertions).
- RQ1 excludes the calendar year as a predictor (the base rate falls from ~30% to ~14% over the cohorts; year would only memorise the cohort); RQ2 keeps release year/month (gross level and seasonality).
- `status == Released` is **not** used as an eligibility filter: it is observed at the 2026 snapshot (after the label window).
- RQ2 release-scale variables (opening theatres, widest release) are confined to supplementary feature sets S0/S1.
- Hyperparameters and decision thresholds are chosen on a validation period only; the test period is scored once after refitting on train + validation.
