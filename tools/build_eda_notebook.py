"""Builds notebooks/01_eda.ipynb from the cell list below (run from repo root, then execute with nbconvert).
Kept in tools/ so the notebook source is reviewable as plain text."""
import nbformat as nbf
from pathlib import Path

C = []
def md(s): C.append(nbf.v4.new_markdown_cell(s.strip("\n")))
def code(s): C.append(nbf.v4.new_code_cell(s.strip("\n")))

md("""
# 01 - Exploratory data analysis: film release, festival and box-office data
DS 6021 final project. Source: read-only snapshot of `comp_ml_project` (assembled 2026-11-04; 378,654 films).

**Research questions**
1. Can we predict whether a festival film gets a US theatrical release?
2. How much incremental predictive value do festival features add when forecasting domestic box office?
3. Can unsupervised learning find distinct release strategies, and do their commercial outcomes differ?

**Sections:** 1 inventory - 2 data quality - 3 missingness - 4 join cardinality - 5 distributions - 6 temporal coverage - 7 selection bias - 8 usable samples per RQ - 9 leakage - 10 recommendations.

*Generated with AI assistance (see `docs/AI_DISCLOSURE.md`). All numbers below are computed by this notebook.*
""")

code("""
import sys, warnings
sys.path.insert(0, "..")
warnings.filterwarnings("ignore")
import numpy as np, pandas as pd, matplotlib.pyplot as plt
from src import prep

pd.set_option("display.width", 170); pd.set_option("display.max_columns", 40)
pd.set_option("display.float_format", "{:,.3f}".format)
plt.rcParams.update({"figure.figsize": (10, 4), "axes.grid": True, "grid.alpha": .3})

films = prep.load_films()
summ = prep.load_summary()
fest = prep.load_festivals()
bom_raw = prep.load("bom")
bom = prep.load_bom()
ratings = prep.load("ratings", usecols=["tmdb_id", "rt_critic", "rt_critic_count", "rt_audience", "metacritic"])
awards = prep.load("awards", usecols=["tmdb_id", "family", "ceremony_year", "result", "source"])
weekly = prep.load("weekly", usecols=["tmdb_id", "release_id", "week_number", "weekly_gross_usd"])
SNAP, HZ = prep.SNAPSHOT, 730
print("snapshot:", SNAP.date(), "| prediction horizon for RQ1:", HZ, "days")
""")

md("## 1. Inventory")
code("""
tabs = {"films": films, "film_summary": summ, "festival_appearances": fest, "box_office_summary (raw)": bom_raw,
        "ratings": ratings, "awards": awards, "weekly_domestic": weekly}
inv = pd.DataFrame({k: {"rows": len(v), "cols": v.shape[1], "non-null tmdb_id": v["tmdb_id"].notna().sum(),
                        "unique tmdb_id": v["tmdb_id"].nunique()} for k, v in tabs.items()}).T
inv
""")
md("""
Known file problems carried over from the snapshot (not fixable here, original repo is read-only):
`windows.csv` is truncated (32 MiB cut mid-row), and `inputs/28_imdb_tmdb_crosswalk.csv` / `imdb.db` are empty stubs. **We do not use `windows.csv`**;
`film_summary.csv` already carries the US dates we need. `box_office_summary.csv` rows with `status == 'none'` have **blank `tmdb_id`** (see 2).
""")

md("## 2. Data quality")
code("""
rep = {}
rep["films: tmdb_id unique"] = films.tmdb_id.is_unique
rep["films: duplicated tconst"] = int(films.tconst.dropna().duplicated().sum())
rep["films: title_type values"] = films.title_type_imdb.dropna().unique().tolist()
rep["films: status counts"] = films.status.value_counts().to_dict()
rep["films: runtime_imdb <40 or >300 min"] = int(((films.runtime_imdb < 40) | (films.runtime_imdb > 300)).sum())
rep["films: budget_tmdb == 0 (placeholder)"] = int((films.budget_tmdb == 0).sum())
rep["films: revenue_tmdb == 0 (placeholder)"] = int((films.revenue_tmdb == 0).sum())
rep["films: release_date_tmdb after snapshot"] = int((films.release_date_tmdb > SNAP).sum())

raw = prep.load("summary", usecols=["tmdb_id", "us_theatrical", "first_festival_date", "us_digital"])
for c in ["us_theatrical", "first_festival_date", "us_digital"]:
    rep[f"summary: {c} unparseable/<1900"] = int(raw[c].notna().sum() - summ[c].notna().sum())
    rep[f"summary: {c} after snapshot"] = int((summ[c] > SNAP).sum())
both = summ.dropna(subset=["us_theatrical", "first_festival_date"])
rep["summary: US theatrical BEFORE first festival (of films with both)"] = f"{(both.us_theatrical < both.first_festival_date).sum():,} of {len(both):,}"
d = summ.dropna(subset=["us_theatrical", "us_digital"])
rep["summary: US digital BEFORE US theatrical"] = f"{(d.us_digital < d.us_theatrical).sum():,} of {len(d):,}"

rep["fest: duplicate (film, festival, date)"] = int(fest.duplicated(["tmdb_id", "fest_qid", "date"]).sum())
rep["fest: date after snapshot"] = int((fest.date > SNAP).sum())
rep["fest: best_score distribution"] = fest.best_score.describe()[["min", "50%", "max"]].to_dict()

b = bom
rep["bom: pages (status ok) / rows"] = f"{len(bom):,} / {len(bom_raw):,}"
rep["bom: 'none' rows with blank tmdb_id"] = int((bom_raw.status.eq("none") & bom_raw.tmdb_id.isna()).sum())
rep["bom: domestic_usd observed"] = int(b.domestic_usd.notna().sum())
rep["bom: domestic_usd <= 0"] = int((b.domestic_usd <= 0).sum())
rep["bom: opening > total gross"] = int((b.domestic_opening_usd > b.domestic_usd).sum())
x = b.merge(summ[["tmdb_id", "us_theatrical"]], on="tmdb_id").dropna(subset=["domestic_release_date", "us_theatrical"])
gap = (x.us_theatrical - x.domestic_release_date).dt.days
rep["bom vs summary US date: exact match"] = f"{(gap == 0).mean():.1%} of {len(x):,}"
rep["bom vs summary US date: |gap| > 30 days"] = int((gap.abs() > 30).sum())
pd.Series(rep, name="value").to_frame()
""")
md("""
**Read-out.** Placeholder zeros in TMDb budget/revenue mean those columns are mostly unusable; some dates are implausible or in the future (scheduled releases);
and BOM "no page" rows cannot be linked to a film, so *absence of a BOM gross is not distinguishable from "never scraped"*.
Ordering inconsistencies (e.g. US theatrical before first festival) are real cases (festival screenings after release) and must be handled by eligibility rules, not deleted silently.
""")

md("## 3. Missingness")
code("""
spine = films.merge(summ.drop(columns=["title", "status", "tconsts"]), on="tmdb_id", how="left", validate="1:1")
assert len(spine) == len(films)
cols = ["year_imdb", "runtime_imdb", "genres_imdb", "original_language", "origin_country", "budget_tmdb", "revenue_tmdb",
        "imdb_votes", "imdb_rating", "popularity", "first_festival_date", "first_theatrical", "us_premiere", "us_theatrical",
        "us_digital", "us_physical"]
miss = spine[cols].isna().mean().sort_values()
ax = (miss * 100).plot.barh(figsize=(8, 5)); ax.set_xlabel("% missing (all 378,654 films)"); plt.show()

bo_cols = ["domestic_usd", "domestic_opening_usd", "opening_theaters", "widest_release", "budget_usd", "mpaa", "distributor", "international_usd"]
print("Missingness among the %d BOM pages:" % len(bom))
(bom[bo_cols].isna().mean() * 100).round(1).to_frame("% missing")
""")
md("""
Missingness is **structural**, not random: `us_theatrical` is null for ~75% of films because most films never get a US run, and festival dates exist only for ~10%.
BOM budget (~2% of all rows) is too sparse to use; `domestic_usd` exists for only a minority of BOM pages (many pages have only international grosses).
""")

md("## 4. Join cardinality")
code("""
def card(right, name, key="tmdb_id"):
    r = right[key].dropna().astype(int); l = set(films[key])
    u = r.drop_duplicates()
    return {"table": name, "rows": len(r), "unique films": len(u), "max rows/film": int(r.value_counts().max()),
            "orphans (not in films)": int((~u.isin(l)).sum()), "% of films covered": 100 * len(u) / len(films)}
card_df = pd.DataFrame([card(summ, "film_summary"), card(fest, "festival_appearances"), card(bom, "box_office_summary (ok)"),
                        card(ratings, "ratings"), card(awards, "awards"), card(weekly, "weekly_domestic")]).set_index("table")
card_df
""")
code("""
# Funnel used throughout: how many films survive each join / condition
fa_films = set(fest.dropna(subset=["date"]).tmdb_id)
us_ok = spine.us_theatrical.notna()
funnel = pd.Series({
    "all films": len(spine),
    "with >=1 festival appearance": spine.tmdb_id.isin(fa_films).sum(),
    "with US theatrical date": us_ok.sum(),
    "festival AND US theatrical date": (spine.tmdb_id.isin(fa_films) & us_ok).sum(),
    "with BOM page": spine.tmdb_id.isin(bom.tmdb_id).sum(),
    "with BOM domestic gross": spine.tmdb_id.isin(bom.dropna(subset=["domestic_usd"]).tmdb_id).sum(),
    "festival AND BOM domestic gross": (spine.tmdb_id.isin(fa_films) & spine.tmdb_id.isin(bom.dropna(subset=["domestic_usd"]).tmdb_id)).sum(),
})
funnel.to_frame("films")
""")
md("""
Joins on `tmdb_id` are 1:1 for `film_summary` and `box_office_summary`, and many-to-one for festivals/awards/weekly (aggregate before joining, never join raw festival rows to film rows or the film grain is inflated).
""")

md("## 5. Feature distributions")
code("""
fig, ax = plt.subplots(2, 3, figsize=(15, 7))
spine.year_imdb.dropna().clip(1900, 2026).hist(bins=60, ax=ax[0, 0]); ax[0, 0].set_title("year_imdb")
spine.runtime_imdb.dropna().clip(0, 240).hist(bins=60, ax=ax[0, 1]); ax[0, 1].set_title("runtime_imdb (min, clipped 240)")
np.log10(spine.imdb_votes.dropna().clip(lower=1)).hist(bins=50, ax=ax[0, 2]); ax[0, 2].set_title("log10 imdb_votes")
np.log10(bom.domestic_usd.dropna()).hist(bins=50, ax=ax[1, 0]); ax[1, 0].set_title("log10 domestic gross (USD), BOM")
fa_n = fest.groupby("tmdb_id").size().clip(upper=10); fa_n.value_counts().sort_index().plot.bar(ax=ax[1, 1]); ax[1, 1].set_title("festival appearances per film (10 = 10+)")
g = prep.explode_genres(spine.genres_imdb).sum().sort_values(ascending=False).head(15)
g.plot.barh(ax=ax[1, 2]).invert_yaxis(); ax[1, 2].set_title("top genres")
plt.tight_layout(); plt.show()
print("Domestic gross quantiles (USD):"); print(bom.domestic_usd.quantile([.05, .25, .5, .75, .95, .99]).round(0).to_dict())
print("Top festivals by appearances:"); fest.fest_label.value_counts().head(10)
""")
md("Domestic gross is extremely right-skewed (median well below the mean) -> model `log1p(domestic_usd)`. Festival counts are heavily concentrated at 1 appearance.")

md("## 6. Temporal coverage")
code("""
yr = lambda s: s.dt.year
t = pd.DataFrame({
    "films (year_imdb)": spine.year_imdb.value_counts(),
    "first festival": yr(spine.first_festival_date).value_counts(),
    "US theatrical": yr(spine.us_theatrical).value_counts(),
    "US theatrical + BOM domestic gross": yr(spine[spine.tmdb_id.isin(bom.dropna(subset=["domestic_usd"]).tmdb_id)].us_theatrical).value_counts(),
}).loc[1990:2027].fillna(0).astype(int)
t.plot(figsize=(11, 4), logy=True, title="Coverage by year (log scale)"); plt.axvline(SNAP.year, color="k", ls=":"); plt.show()
t.loc[[2000, 2005, 2010, 2015, 2019, 2020, 2021, 2022, 2023, 2024, 2025, 2026, 2027]]
""")
code("""
# time from first festival to US theatrical (festival films with both)
b = summ.dropna(subset=["first_festival_date", "us_theatrical"])
lag = (b.us_theatrical - b.first_festival_date).dt.days
print(lag.describe().round(0).to_dict())
lag[(lag > -400) & (lag < 1500)].hist(bins=100); plt.axvline(0, color="r"); plt.title("US theatrical minus first festival (days)"); plt.show()
print("share of 0..730 days:", ((lag >= 0) & (lag <= HZ)).mean().round(3), "| negative:", (lag < 0).mean().round(3), "| >730:", (lag > HZ).mean().round(3))
""")
md("""
Festival data starts to thicken after ~2000 and the US-theatrical and BOM series are thinner after 2020 (pandemic) and at the right edge (releases not yet happened at the 2026-11 snapshot).
Many festival films reach US theatres *before* their (TMDb-recorded) festival date, so the first-festival date is not always a pre-release event.
""")

md("## 7. Selection bias")
code("""
# 7a. RQ1: right-censoring. US-release rate of festival films by first-festival year
f1 = spine[spine.tmdb_id.isin(fa_films)].copy()
f1["fy"] = f1.first_festival_date.dt.year
maj = fest[fest.is_major].groupby("tmdb_id").size()
f1["major"] = f1.tmdb_id.isin(maj.index)
f1["us_any"] = f1.us_theatrical.notna()
f1["us_after"] = f1.us_theatrical.notna() & (f1.us_theatrical >= f1.first_festival_date)
rate = f1[(f1.fy >= 2000)].groupby("fy").agg(n=("us_any", "size"), us_any=("us_any", "mean"), us_after_fest=("us_after", "mean"))
rate.tail(14)
""")
code("""
fig, ax = plt.subplots(1, 2, figsize=(14, 4))
rate["us_after_fest"].plot(ax=ax[0], title="festival films: share with US theatrical on/after first festival"); ax[0].axvline(2024.8, color="r", ls=":")
f1[f1.fy.between(2000, 2024)].groupby(["fy", "major"]).us_after.mean().unstack().plot(ax=ax[1], title="by major-festival flag"); plt.show()
print("Overall rate, 2000-2024, major vs not:"); f1[f1.fy.between(2000, 2024)].groupby("major").us_after.agg(["size", "mean"])
""")
code("""
# 7b. RQ2: who has an observable domestic gross? (BOM covers films with a theatrical release since 2000; most pages lack domestic)
us = spine[us_ok & spine.us_theatrical.dt.year.between(2000, 2024)].copy()
us["has_dom"] = us.tmdb_id.isin(bom.dropna(subset=["domestic_usd"]).tmdb_id)
us["festival"] = us.tmdb_id.isin(fa_films)
us["votes_q"] = pd.qcut(us.imdb_votes.fillna(0).rank(method="first"), 5, labels=["Q1 low", "Q2", "Q3", "Q4", "Q5 high"])
print("US-released 2000-24 films:", len(us), "| with domestic gross:", us.has_dom.sum())
print(us.groupby("festival").has_dom.agg(["size", "mean"]).rename(columns={"mean": "share with domestic gross"}))
print(us.groupby("votes_q").has_dom.mean().round(3).to_frame("share with domestic gross by IMDb-vote quintile"))
cmp = pd.DataFrame({"US-released": us[["runtime_imdb", "imdb_votes"]].median(), "with domestic gross": us[us.has_dom][["runtime_imdb", "imdb_votes"]].median()})
cmp
""")
md("""
**Selection bias summary**
- **RQ1:** festival films are not a random film sample (they are selected for art-house/international profile). Only films that TMDb users catalogued with festival notes appear, so festival coverage depends on how well documented the film is. Recent cohorts are right-censored; we use a fixed 730-day horizon and drop cohorts newer than snapshot-730d.
- **RQ2:** gross is observed only for BOM-listed US releases, and coverage rises sharply with popularity (IMDb-vote quintile table above). Conclusions apply to *releases with reported domestic grosses*, i.e. mostly wide/commercial or well-documented limited releases. Small festival-only art-house releases with unreported grosses are invisible, which biases festival's measured value (likely toward films that did get distribution).
- **RQ3:** release-strategy features exist mostly for the same documented subset; clusters describe that subset only.
""")

md("## 8. Usable sample sizes per research question")
md("""
**Eligibility rules (proposed; encoded below):**
- **RQ1** unit = festival film. Index date = first festival date (valid, 2000-01-01 .. snapshot-730d). Drop films already in US theatres before the index date. Label = US theatrical date within [index, index+730d]. Features only from information at/before index + 90d (festival circuit start) and static metadata.
- **RQ2** unit = US-released film 2000-2024 with BOM `domestic_usd > 0`, BOM and summary US dates agreeing within 30 days. Target = `log1p(domestic_usd)`. Festival features cut off strictly before the US theatrical date.
- **RQ3** unit = US-released film 2000-2024 with enough timing fields to build strategy features; outcomes held out of clustering.
""")
code("""
a = []
def step(name, n): a.append((name, int(n)))

# ---- RQ1
first = fest.dropna(subset=["date"]).groupby("tmdb_id").date.min()
q1 = spine[spine.tmdb_id.isin(first.index)].copy(); q1["index_date"] = q1.tmdb_id.map(first)
step("RQ1 festival films (valid festival date)", len(q1))
q1 = q1[q1.index_date.between("2000-01-01", SNAP - pd.Timedelta(days=HZ))]; step("  index date in [2000, snapshot-730d]", len(q1))
q1 = q1[q1.status.eq("Released")]; step("  TMDb status == Released", len(q1))
already = q1.us_theatrical.notna() & (q1.us_theatrical < q1.index_date)
q1 = q1[~already]; step("  drop already in US theatres before index (%d)" % already.sum(), len(q1))
q1["y"] = (q1.us_theatrical.notna() & (q1.us_theatrical <= q1.index_date + pd.Timedelta(days=HZ))).astype(int)
q1 = q1.dropna(subset=["runtime_imdb", "genres_imdb"]); step("  complete runtime + genres (final RQ1 sample)", len(q1))
print("RQ1 positive rate: %.3f | positives %d | negatives %d" % (q1.y.mean(), q1.y.sum(), (1 - q1.y).sum()))
print("  positives with US date within 7 days of index (possible US-festival date mis-typed as theatrical):", int(((q1.us_theatrical - q1.index_date).dt.days.between(0, 7) & (q1.y == 1)).sum()))

# ---- RQ2
q2 = spine.merge(bom[["tmdb_id", "domestic_usd", "domestic_opening_usd", "opening_theaters", "widest_release", "mpaa", "domestic_release_date", "distributor", "budget_usd"]], on="tmdb_id", how="inner", validate="1:1")
step("RQ2 films with BOM page", len(q2))
q2 = q2[q2.domestic_usd > 0]; step("  domestic_usd > 0", len(q2))
q2 = q2[q2.us_theatrical.dt.year.between(2000, 2024)]; step("  US theatrical date in 2000-2024", len(q2))
q2 = q2[(q2.us_theatrical - q2.domestic_release_date).dt.days.abs().le(30)]; step("  BOM and summary US dates agree (<=30d)", len(q2))
q2 = q2.dropna(subset=["runtime_imdb", "genres_imdb"]); step("  complete runtime + genres (final RQ2 sample)", len(q2))
ff = prep.festival_features(fest, asof=q2.set_index("tmdb_id").us_theatrical)
q2 = q2.merge(ff, on="tmdb_id", how="left"); q2["any_festival"] = q2.n_fest_appearances.notna().astype(int)
step("    of which with >=1 festival before US release", q2.any_festival.sum()); step("    of which with a MAJOR festival before US release", (q2.n_major_festivals > 0).sum())
step("    of which with budget_usd", q2.budget_usd.notna().sum())

# ---- RQ3
q3 = spine[us_ok & spine.us_theatrical.dt.year.between(2000, 2024)].copy(); step("RQ3 US-released 2000-2024", len(q3))
q3 = q3.merge(bom[["tmdb_id", "domestic_usd", "domestic_opening_usd", "opening_theaters", "widest_release"]], on="tmdb_id", how="left")
q3["lag_fest_to_us"] = prep.days_between(q3.first_festival_date, q3.us_theatrical)
q3["lag_any_to_us"] = prep.days_between(q3.earliest_any, q3.us_theatrical)
q3["lag_us_to_digital"] = prep.days_between(q3.us_theatrical, q3.us_digital)
q3["lag_us_to_physical"] = prep.days_between(q3.us_theatrical, q3.us_physical)
feat = ["lag_fest_to_us", "lag_any_to_us", "lag_us_to_digital", "lag_us_to_physical", "opening_theaters", "widest_release"]
print("RQ3 feature availability among US-released films:"); print((q3[feat].notna().mean() * 100).round(1).to_string())
step("  complete: lag_any_to_us + opening_theaters + widest_release", q3.dropna(subset=["lag_any_to_us", "opening_theaters", "widest_release"]).shape[0])
step("  complete: above + lag_us_to_digital", q3.dropna(subset=["lag_any_to_us", "opening_theaters", "widest_release", "lag_us_to_digital"]).shape[0])
step("  complete: above + lag_fest_to_us (festival films only)", q3.dropna(subset=feat[:1] + ["lag_any_to_us", "opening_theaters", "widest_release", "lag_us_to_digital"]).shape[0])
step("  complete core (any_to_us, opening_theaters, widest) AND domestic_usd outcome", q3.dropna(subset=["lag_any_to_us", "opening_theaters", "widest_release", "domestic_usd"]).shape[0])
pd.DataFrame(a, columns=["step", "films"]).set_index("step")
""")
code("""
print("Negative lags (US theatrical before earliest date anywhere) in RQ3 pool:", int((q3.lag_any_to_us < 0).sum()))
print("lag_any_to_us quantiles:", q3.lag_any_to_us.quantile([.05, .25, .5, .75, .95]).round(0).to_dict())
print("lag_us_to_digital quantiles:", q3.lag_us_to_digital.quantile([.05, .25, .5, .75, .95]).round(0).to_dict())
print("opening_theaters quantiles:", q3.opening_theaters.quantile([.05, .25, .5, .75, .95]).round(0).to_dict())
q1.y.value_counts(normalize=True).to_frame("RQ1 label balance")
""")

md("## 9. Data leakage review")
md("""
| Candidate variable | RQ | Problem | Verdict |
|---|---|---|---|
| `film_summary.n_countries`, `n_entries`, `n_festivals`, `earliest_any` | 1 | Computed over **all** release entries, including the US release that defines the label | **Exclude** |
| `us_premiere`, `us_digital`, `us_physical`, `first_theatrical_cc == 'US'` | 1 | Post-/at-label US events | **Exclude** |
| Festival appearances dated **after** the cutoff (or after US release) | 1, 2 | Look-ahead; also festival screenings often follow release | Use only `date < cutoff` (`prep.festival_features(asof=...)`) |
| `imdb_rating`, `imdb_votes`, TMDb `vote_count`, `popularity`, `revenue_tmdb` | 1, 2 | Measured at 2026 snapshot, driven by exposure *after* release; revenue_tmdb is the outcome itself | **Exclude** |
| `ratings.csv` (RT, Metacritic, audience) | 1, 2 | Post-release reviews | Exclude (or only pre-release critic scores from festival, not available as-of-date) |
| `awards.csv` | 1, 2 | Ceremony usually after release; festival awards may precede release but dates are ceremony-year only | Exclude except festival awards with year < release year (optional) |
| `distributors.csv`, BOM `distributor` | 1, 2 | US distributor existence/identity *is* the US release; BOM page existence implies release | **Exclude for RQ1**; RQ2 only as a labelled "with distribution info" scenario |
| BOM `opening_usd`, `weekly_domestic`, `international_usd`, `worldwide_usd` | 2 | Outcome components | **Exclude** |
| BOM `opening_theaters`, `widest_release` | 2 | Known near release but strongly encode distributor confidence/marketing; nearly deterministic of gross | Separate ablation tier, not in the festival-value comparison baseline |
| BOM `mpaa` | 2 | Assigned pre-release | OK |
| `budget_usd` / `budget_tmdb` | 2 | Legit pre-release but <3% coverage, 0 placeholders | Do not use |
| Outcomes (`domestic_usd`, opening, weekly) | 3 | Using them to cluster would make "outcome differences" circular | Hold out; use only to compare clusters |
| Random train/test split | all | Franchise, director, year drift | Use **time-based** split (train earlier years, test later) |
""")
code("""
# Empirical leakage checks (not proof, but a smell test)
# (a) RQ1: do whole-record counts predict the label better than pre-cutoff festival info?
cut = (q1.set_index("tmdb_id").index_date + pd.Timedelta(days=90))
ffq1 = prep.festival_features(fest, asof=cut)
t1 = q1.merge(ffq1, on="tmdb_id", how="left").fillna({"n_distinct_festivals": 0, "n_major_festivals": 0, "any_major_festival": 0})
rows = {}
for c in ["n_countries", "n_entries", "n_festivals", "imdb_votes", "vote_count", "popularity", "runtime_imdb", "n_distinct_festivals", "n_major_festivals", "any_major_festival"]:
    rows[c] = t1[[c, "y"]].corr(method="spearman").iloc[0, 1]
pd.Series(rows, name="Spearman with RQ1 label").sort_values(ascending=False).to_frame()
""")
code("""
# (b) RQ1: how many festival appearances come AFTER the US theatrical date (would leak if not cut off)?
fx = fest.merge(summ[["tmdb_id", "us_theatrical"]], on="tmdb_id")
fx = fx.dropna(subset=["us_theatrical"])
print("festival rows for US-released films: %d | dated after US theatrical: %.1f%%" % (len(fx), 100 * (fx.date > fx.us_theatrical).mean()))
# (c) RQ2: correlation of candidate features with log domestic gross
q2["y"] = prep.log1p_usd(q2.domestic_usd)
c = {k: q2[[k, "y"]].corr(method="spearman").iloc[0, 1] for k in ["imdb_votes", "vote_count", "popularity", "revenue_tmdb", "domestic_opening_usd", "opening_theaters", "widest_release",
                                                              "runtime_imdb", "n_distinct_festivals", "n_major_festivals", "any_festival", "year_imdb"]}
pd.Series(c, name="Spearman with log1p(domestic_usd)").sort_values(ascending=False).to_frame()
""")
code("""
# (d) RQ2: festival information vs. distribution scale (confounding: festival films may simply be wider releases)
q2.groupby("any_festival").agg(n=("y", "size"), median_gross=("domestic_usd", "median"), median_widest=("widest_release", "median"), share_major=("n_major_festivals", lambda s: (s > 0).mean()))
""")

md("## 10. Recommendations")
md("""
**Common:** one film = one row keyed by `tmdb_id`; aggregate festivals before joining; require `status == Released`; use a **time-based split** (e.g. train on index/release years <= 2018, validate 2019-2021, test 2022-2024, excluding 2020 sensitivity as a separate check); report base rates and PR-AUC/log-loss, not just accuracy.

**RQ1 (classification)**
- Target: `y = US theatrical date within 730 days of first festival date` (use the sample from section 8).
- Features: static metadata (runtime, genres, original language, origin country, year), festival-circuit features measured through first festival + 90 days (festival count, major-festival flag, best match score, number of distinct festivals), optionally country-of-origin == US.
- Avoid: everything in the leakage table; do not use `n_countries/n_entries/earliest_any`.
- Models: regularised logistic regression baseline -> gradient boosting; compare with a metadata-only baseline.
- Risk: censoring (handled by horizon), 0-7 day coincidences between festival and "theatrical" dates, festival-registry matching errors (`best_score`, `review_queue.csv`).

**RQ2 (regression, incremental value)**
- Target: `log1p(domestic_usd)`; eligible = section-8 RQ2 sample (BOM domestic gross known).
- Nested models on the *same rows*: (M0) year, runtime, genres, language/country, MPAA; (M1) = M0 + festival features cut off before US release; (M2, optional separate tier) = M1 + `opening_theaters`/`widest_release`. Report out-of-time R2/RMSE deltas with bootstrap CIs, and by subgroup (wide vs limited).
- Caveat to state: sample is conditional on a BOM-reported gross; festival's value may be overstated/understated by this selection; budget/cast power is not controlled (budget unusable).

**RQ3 (unsupervised)**
- Features (strategy only): `lag_any_to_us`, `lag_us_to_digital`, `opening_theaters` and/or `widest_release` (log), festival-first indicator and `lag_fest_to_us` where available; standardise, use log/winsorise lags, k-means/GMM with k chosen by silhouette + stability.
- Outcomes (domestic gross, opening, per-theatre average) are **held out** and compared across clusters (Kruskal-Wallis / bootstrap CIs).
- Digital-window features are sparse (see availability table) so the main clustering sample is the 'core' complete-case set; report how the digital variant differs.

**Not done / known limits:** `windows.csv` truncated and not used (per-country windows, limited-to-wide gaps would need the full file); budgets and cast data are too sparse/unlinked; BOM absence is ambiguous.
""")

nb = nbf.v4.new_notebook(); nb.cells = C
nb.metadata["kernelspec"] = {"name": "python3", "display_name": "Python 3", "language": "python"}
Path("notebooks/01_eda.ipynb").write_text(nbf.writes(nb))
print("wrote", len(C), "cells")
