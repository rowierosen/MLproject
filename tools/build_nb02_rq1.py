"""Builds notebooks/02_rq1_festival_us_release.ipynb (run from repo root; then execute with nbconvert)."""
import sys
sys.path.insert(0, "tools")
from nbutil import NB

nb = NB()
nb.md("""
# 02 - RQ1: Will a festival film get a US theatrical release within 12 months?

**Motivation.** Festivals are the main discovery channel for films without a studio behind them. A distributor, sales agent or programmer
would like to know, *at the moment a film premieres at a festival*, how likely it is to reach US theatres. A usable model must rely only on what is
known at that moment, so this notebook is built around a strict prediction time and chronological validation.

**Design (from the EDA and `docs/LEAKAGE_AND_DESIGN.md`)**

| Item | Choice |
|---|---|
| Unit | film with a recorded festival appearance (`festival_appearances.csv`) |
| Prediction time *t* | first festival date (supplementary run: first festival + 90 days) |
| Label `y` | 1 if a US theatrical date is recorded within **365 days** of the first festival date, else 0 |
| Eligibility | first festival in [2000-01-01, snapshot - 365 d] so every film has a full, observable 12-month window; not already in US theatres before *t* |
| Features | static metadata + festival information dated on/before *t* |
| Validation | chronological by first-festival year: train <= 2018, validation 2019-2020 (tuning), test 2021+ |
| Preprocessing | imputation, scaling, one-hot and genre vocabulary all learned inside sklearn pipelines fit on training rows only |

**Missing data / negatives.** `y = 0` means *no US theatrical release is recorded* in TMDb/Box Office Mojo within the window; it is **not** a confirmed
non-release (a small US release can be missing). We keep these as negatives because a recorded release is the only observable outcome, we cap the
horizon so every film has had a full year to appear, and we check how sensitive the results are to the noisiest positives (section 8).
Missing runtime/genre/country are never filled with zero: numerics get a median + a missing-indicator, categoricals get an explicit `missing` level.

*Generated with AI assistance - see `docs/AI_DISCLOSURE.md`.*
""")

nb.code("""
import sys, warnings
sys.path.insert(0, "..")
warnings.filterwarnings("ignore")
import numpy as np, pandas as pd, matplotlib.pyplot as plt
from sklearn.pipeline import Pipeline
from sklearn.model_selection import ParameterGrid
from sklearn.linear_model import LogisticRegression
from sklearn.neighbors import KNeighborsClassifier
from sklearn.tree import DecisionTreeClassifier, plot_tree
from sklearn.ensemble import RandomForestClassifier
from sklearn.dummy import DummyClassifier
from sklearn.metrics import average_precision_score, roc_auc_score, roc_curve, precision_recall_curve
from sklearn.calibration import calibration_curve
from sklearn.inspection import permutation_importance
from src import datasets as D, modeling as M, prep

SEED = 6021
pd.set_option("display.width", 180); pd.set_option("display.max_columns", 40); pd.set_option("display.float_format", "{:,.3f}".format)
plt.rcParams.update({"figure.figsize": (10, 4), "axes.grid": True, "grid.alpha": .3})

d, funnel = D.build_rq1(offset_days=0, horizon_days=365)
funnel
""")

nb.md("""
## 1. Sample and chronological split
""")
nb.code("""
tr, va, te = M.chrono_split(d, "index_year", train_end=2018, val_end=2020)
split = pd.DataFrame({"films": [tr.sum(), va.sum(), te.sum()],
                      "US release within 12 mo": [d.y[tr].sum(), d.y[va].sum(), d.y[te].sum()],
                      "positive rate": [d.y[tr].mean(), d.y[va].mean(), d.y[te].mean()]},
                     index=["train (first festival <= 2018)", "validation (2019-2020)", "test (2021+)"])
split
""")
md_drift = """
The positive rate **falls sharply over time** (about one third of festival films before 2016, about 14% after 2020). Festival coverage in TMDb expanded
to many more (smaller) festivals, so recent festival films are a broader and less commercial group. Consequences: (1) probabilities will be
miscalibrated on the test period, so we judge models mainly on ranking metrics (ROC-AUC, PR-AUC) and report calibration openly; (2) the test period is a
genuine out-of-time shift, which is exactly what a deployed model would face.
"""
nb.md(md_drift)

nb.md("## 2. Exploratory views of the modelling sample")
nb.code("""
fig, ax = plt.subplots(1, 3, figsize=(17, 4))
yr = d.groupby("index_year").y.agg(["size", "mean"])
ax[0].bar(yr.index, yr["size"], color="lightgray"); ax[0].set_ylabel("festival films"); ax[0].set_xlabel("first-festival year")
a2 = ax[0].twinx(); a2.plot(yr.index, yr["mean"], "r-o", ms=3); a2.set_ylabel("share with US release in 12 mo", color="r"); a2.set_ylim(0, .5)
ax[0].set_title("Sample size and base rate by cohort")

d["tier"] = np.select([d.n_top5_festivals > 0, d.n_major_festivals > 0], ["top-5 festival", "other major"], "other festival")
t = d.groupby("tier").y.agg(["mean", "size"]).loc[["top-5 festival", "other major", "other festival"]]
ax[1].bar(t.index, t["mean"], color=["#2a9d8f", "#e9c46a", "#bbbbbb"])
for i, (m, n) in enumerate(zip(t["mean"], t["size"])): ax[1].text(i, m + .01, f"{m:.0%}\\n(n={n:,})", ha="center")
ax[1].set_ylim(0, .8); ax[1].set_title("US-release rate by first-festival tier")

pos = d[d.y == 1]
ax[2].hist(pos.days_to_us.clip(0, 365), bins=73, color="steelblue")
ax[2].set_title("Positives: days from first festival to US theatrical"); ax[2].set_xlabel("days")
plt.tight_layout(); plt.show()
print("Positives within 0-7 days of the festival date (possible festival screenings recorded as theatrical):", int(d.near_festival_release.sum()))
""")
nb.code("""
miss = d[D.STATIC_NUM + D.STATIC_CAT + [D.GENRE_COL] + D.RQ1_FEST_NUM].isna().mean().mul(100).round(2)
print("Missing values (%), only columns with any missing:"); miss[miss > 0].to_frame("% missing")
""")
nb.md("""
Missingness is small for the static metadata (runtime 2.4%, genres 1.4%, country 0.2%), and festival features exist for every film by construction.
We keep these rows and impute inside the training pipeline (with indicators) instead of dropping them.
""")

nb.md("""
## 3. Feature engineering and leakage controls

*Static metadata:* runtime, genres (multi-hot, vocabulary learned on training rows), original language, primary origin country, US-origin flag, genres-missing flag.
*Festival information at prediction time:* number of festival appearances, distinct festivals, major festivals, top-5 festivals (Cannes, Venice, Berlin, Sundance, TIFF),
best festival-name match score, and whether the first festival was a major one. All use appearances dated **on or before *t*** (`prep.festival_features(asof=t, inclusive=True)`).

*Deliberately excluded* (see leakage table): `n_entries`, `n_countries`, `n_festivals`, `earliest_any`, `us_premiere/digital/physical`, IMDb votes/rating, TMDb votes/popularity/revenue,
ratings, awards, distributors, anything from Box Office Mojo, and the calendar year (the base rate drifts; year would only memorise the cohort).
""")
nb.code("""
NUM = D.STATIC_NUM + D.RQ1_FEST_NUM
CAT = D.STATIC_CAT
GENRE = D.GENRE_COL
FEATURES = NUM + CAT + [GENRE]
BANNED = {"n_entries", "n_countries", "n_festivals", "earliest_any", "us_premiere", "us_digital", "us_physical", "us_theatrical",
          "imdb_votes", "imdb_rating", "vote_count", "popularity", "revenue_tmdb", "days_to_us", "near_festival_release", "y", "index_year"}
assert not BANNED & set(FEATURES), "banned column in feature list"
print(len(FEATURES), "raw features:", FEATURES)

# independent check that festival features respect the cutoff: recompute from the raw festival table for 300 random films
raw = prep.load_festivals().dropna(subset=["date"])
s = d.sample(300, random_state=SEED)[["tmdb_id", "index_date", "n_fest_appearances"]]
r = raw[raw.tmdb_id.isin(s.tmdb_id)].merge(s[["tmdb_id", "index_date"]], on="tmdb_id")
cnt = r[r.date <= r.index_date].groupby("tmdb_id").size().reindex(s.tmdb_id).values
assert (s.n_fest_appearances.values == cnt).all()
print("cutoff check passed: n_fest_appearances equals the raw count of appearances dated <= t for 300 sampled films")
""")

nb.md("""
## 4. Models and evaluation protocol

For every model: (1) choose hyperparameters by **average precision on the validation years** after fitting on the training years only; (2) choose the decision
threshold that maximises F1 on validation; (3) refit on train + validation with the chosen hyperparameters (more recent data matters under drift);
(4) score once on the 2021+ test years. Preprocessing lives inside the sklearn `Pipeline`, so it is always fit on the rows used to fit the model.

Class models from the course come first (logistic regression, KNN, decision tree, random forest); CatBoost is a supplementary comparison.
Baselines: the training prevalence (no information) and a logistic regression on static metadata only.
""")
nb.code("""
def pipe(model, num=NUM, scale=True):
    return Pipeline([("pre", M.make_preprocessor(num, CAT, GENRE, scale=scale)), ("clf", model)])


def run_model(name, factory, grid, num=NUM, data=None, masks=None):
    data = d if data is None else data
    tr_, va_, te_ = masks if masks is not None else (tr, va, te)
    X, y = data[num + CAT + [GENRE]], data["y"]
    best_ap, best_params, best_p = -1, None, None
    for params in ParameterGrid(grid):
        p = pipe(factory(**params), num).fit(X[tr_], y[tr_]).predict_proba(X[va_])[:, 1]
        ap = average_precision_score(y[va_], p)
        if ap > best_ap:
            best_ap, best_params, best_p = ap, params, p
    thr = M.best_f1_threshold(y[va_], best_p)
    final = pipe(factory(**best_params), num).fit(X[tr_ | va_], y[tr_ | va_])
    p_te = final.predict_proba(X[te_])[:, 1]
    return {"params": best_params, "val_ap": best_ap, "p_test": p_te, "model": final, "mean_pred": p_te.mean(),
            **M.cls_metrics(y[te_], p_te, thr)}


specs = {
    "Baseline: training prevalence": (DummyClassifier, {"strategy": ["prior"]}),
    "Logistic regression": (lambda **k: LogisticRegression(max_iter=3000, **k), {"C": [0.01, 0.1, 1, 10]}),
    "KNN": (KNeighborsClassifier, {"n_neighbors": [25, 75, 200, 400], "weights": ["uniform", "distance"]}),
    "Decision tree": (lambda **k: DecisionTreeClassifier(random_state=SEED, **k), {"max_depth": [3, 5, 8, 12], "min_samples_leaf": [20, 50, 100]}),
    "Random forest": (lambda **k: RandomForestClassifier(n_estimators=300, n_jobs=-1, random_state=SEED, **k),
                      {"min_samples_leaf": [3, 10, 30], "max_features": ["sqrt", 0.3]}),
}
try:
    from catboost import CatBoostClassifier
    specs["CatBoost (supplementary)"] = (lambda **k: CatBoostClassifier(verbose=0, allow_writing_files=False, random_seed=SEED, thread_count=4, iterations=300, learning_rate=0.05, **k), {"depth": [4, 6]})
except ImportError:
    print("catboost not installed - skipping the optional model")

results = {name: run_model(name, f, g) for name, (f, g) in specs.items()}
results["Logistic (metadata only)"] = run_model("Logistic (metadata only)", specs["Logistic regression"][0], specs["Logistic regression"][1], num=D.STATIC_NUM)
y_te = d.y[te].values
print("test films:", len(y_te), "| test prevalence: %.3f" % y_te.mean())
""")
nb.code("""
def boot_ci(y, p, metric, n=300, seed=SEED):
    rng = np.random.default_rng(seed); vals = []
    for _ in range(n):
        i = rng.integers(0, len(y), len(y))
        if y[i].min() != y[i].max():
            vals.append(metric(y[i], p[i]))
    return np.percentile(vals, [2.5, 97.5])

rows = []
for name, r in results.items():
    a_lo, a_hi = boot_ci(y_te, r["p_test"], roc_auc_score); p_lo, p_hi = boot_ci(y_te, r["p_test"], average_precision_score)
    rows.append({"model": name, "ROC-AUC": r["roc_auc"], "AUC 95% CI": f"[{a_lo:.3f}, {a_hi:.3f}]", "PR-AUC": r["pr_auc"], "PR 95% CI": f"[{p_lo:.3f}, {p_hi:.3f}]",
                 "log loss": r["log_loss"], "Brier": r["brier"], "F1@val thr": r["f1@thr"], "thr": r["thr"], "mean pred": r["mean_pred"], "val AP": r["val_ap"], "chosen params": r["params"]})
table = pd.DataFrame(rows).set_index("model").sort_values("PR-AUC", ascending=False)
print("Test prevalence (= PR-AUC of an uninformative model): %.3f" % y_te.mean())
table
""")

nb.md("## 5. Visual comparison")
nb.code("""
show = ["Logistic regression", "KNN", "Decision tree", "Random forest"] + [n for n in results if n.startswith("CatBoost")] + ["Logistic (metadata only)"]
fig, ax = plt.subplots(1, 3, figsize=(18, 4.5))
for n in show:
    p = results[n]["p_test"]
    fpr, tpr, _ = roc_curve(y_te, p); ax[0].plot(fpr, tpr, label=f"{n} ({results[n]['roc_auc']:.3f})", ls="--" if "only" in n else "-")
    pr, rc, _ = precision_recall_curve(y_te, p); ax[1].plot(rc, pr, label=f"{n} ({results[n]['pr_auc']:.3f})", ls="--" if "only" in n else "-")
ax[0].plot([0, 1], [0, 1], "k:"); ax[0].set_title("ROC (test 2021+)"); ax[0].set_xlabel("FPR"); ax[0].set_ylabel("TPR"); ax[0].legend(fontsize=7)
ax[1].axhline(y_te.mean(), color="k", ls=":"); ax[1].set_title("Precision-recall (test)"); ax[1].set_xlabel("recall"); ax[1].set_ylabel("precision"); ax[1].legend(fontsize=7)
for n in ["Logistic regression", "Random forest"]:
    frac, mp = calibration_curve(y_te, results[n]["p_test"], n_bins=10, strategy="quantile"); ax[2].plot(mp, frac, "o-", label=n)
ax[2].plot([0, .6], [0, .6], "k:"); ax[2].set_title("Calibration on the test years"); ax[2].set_xlabel("mean predicted"); ax[2].set_ylabel("observed rate"); ax[2].legend()
plt.tight_layout(); plt.show()
""")
nb.code("""
# stability over time: test AUC by first-festival year
yrs = d.loc[te, "index_year"].values
by_year = pd.DataFrame({n: {int(y): roc_auc_score(y_te[yrs == y], results[n]["p_test"][yrs == y]) for y in np.unique(yrs)} for n in ["Logistic regression", "Decision tree", "Random forest", "Logistic (metadata only)"]})
by_year["n films"] = pd.Series(yrs).value_counts().sort_index().values
by_year["positive rate"] = [y_te[yrs == y].mean() for y in np.unique(yrs)]
by_year
""")

nb.md("## 6. Interpretation of the fitted models")
nb.code("""
lr = results["Logistic regression"]["model"]
names = lr["pre"].get_feature_names_out()
coef = pd.Series(lr["clf"].coef_[0], index=[n.split("__", 1)[1] for n in names]).sort_values()
print("Logistic regression (C=%s). Numeric features are standardized, so coefficients are log-odds per 1 SD; one-hot/genre are log-odds per 0/1." % results["Logistic regression"]["params"]["C"])
fig, ax = plt.subplots(1, 2, figsize=(15, 5))
pd.concat([coef.head(10), coef.tail(10)]).plot.barh(ax=ax[0])
ax[0].set_title("Largest logistic coefficients (negative / positive)")
rf = results["Random forest"]["model"]
X_te = d.loc[te, FEATURES]
pi = permutation_importance(rf, X_te, y_te, scoring="average_precision", n_repeats=5, random_state=SEED, n_jobs=1)
imp = pd.Series(pi.importances_mean, index=FEATURES).sort_values()
imp.plot.barh(ax=ax[1]); ax[1].set_title("Random forest permutation importance\\n(drop in test PR-AUC when a column is shuffled)")
plt.tight_layout(); plt.show()
print("Most negative / positive logistic coefficients:")
print(pd.concat([coef.head(8), coef.tail(8)]).round(3).to_string())
print("\\nRandom forest permutation importance (drop in test PR-AUC):")
print(imp.sort_values(ascending=False).round(4).to_string())
""")
nb.code("""
viz = pipe(DecisionTreeClassifier(max_depth=3, min_samples_leaf=100, random_state=SEED)).fit(d.loc[tr | va, FEATURES], d.y[tr | va])
plt.figure(figsize=(18, 7))
plot_tree(viz["clf"], feature_names=[n.split("__", 1)[1] for n in viz["pre"].get_feature_names_out()], class_names=["no US release", "US release"], filled=True, proportion=True, fontsize=8, impurity=False)
plt.title("Illustrative depth-3 decision tree (train + validation)"); plt.show()
""")

nb.md("""
## 7. How much do festival features add? (diagnostic)
The logistic model with festival features is compared with the metadata-only logistic model on the same test films. This isolates the festival signal available *at the premiere*.
""")
nb.code("""
cmp = pd.DataFrame({k: {"ROC-AUC": results[k]["roc_auc"], "PR-AUC": results[k]["pr_auc"], "log loss": results[k]["log_loss"]} for k in ["Logistic (metadata only)", "Logistic regression"]}).T
cmp["PR-AUC lift vs prevalence"] = cmp["PR-AUC"] / y_te.mean()
cmp
""")
nb.code("""
# paired bootstrap on the same test films: full logistic minus metadata-only logistic
p_full, p_meta = results["Logistic regression"]["p_test"], results["Logistic (metadata only)"]["p_test"]
rng = np.random.default_rng(SEED); dauc, dap = [], []
for _ in range(500):
    i = rng.integers(0, len(y_te), len(y_te))
    dauc.append(roc_auc_score(y_te[i], p_full[i]) - roc_auc_score(y_te[i], p_meta[i]))
    dap.append(average_precision_score(y_te[i], p_full[i]) - average_precision_score(y_te[i], p_meta[i]))
print("delta ROC-AUC (festival features added): %.3f, 95%% CI [%.3f, %.3f]" % (roc_auc_score(y_te, p_full) - roc_auc_score(y_te, p_meta), *np.percentile(dauc, [2.5, 97.5])))
print("delta PR-AUC  (festival features added): %.3f, 95%% CI [%.3f, %.3f]" % (average_precision_score(y_te, p_full) - average_precision_score(y_te, p_meta), *np.percentile(dap, [2.5, 97.5])))
""")

nb.md("""
## 8. Sensitivity checks
**(a) Noisy positives.** 818 positives have a US "theatrical" date 0-7 days after the festival date, which may be a US festival screening typed as theatrical. We drop those films and re-evaluate.
**(b) Later prediction time.** Predict at *first festival + 90 days* instead (festival circuit information accumulates), restricting to films not yet in US theatres at that point; the label window still ends 365 days after the first festival.
""")
nb.code("""
sens = {}
d_s = d[d.near_festival_release == 0].reset_index(drop=True)
m_s = M.chrono_split(d_s, "index_year", 2018, 2020)
for n in ["Logistic regression", "Random forest"]:
    r = run_model(n, specs[n][0], specs[n][1], data=d_s, masks=m_s)
    sens[("(a) drop 0-7 day positives", n)] = {"films (test)": int(m_s[2].sum()), "prevalence": d_s.y[m_s[2]].mean(), "ROC-AUC": r["roc_auc"], "PR-AUC": r["pr_auc"]}

d90, f90 = D.build_rq1(offset_days=90, horizon_days=365)
m90 = M.chrono_split(d90, "index_year", 2018, 2020)
for n in ["Logistic regression", "Random forest"]:
    r = run_model(n, specs[n][0], specs[n][1], data=d90, masks=m90)
    sens[("(b) predict at festival + 90 d", n)] = {"films (test)": int(m90[2].sum()), "prevalence": d90.y[m90[2]].mean(), "ROC-AUC": r["roc_auc"], "PR-AUC": r["pr_auc"]}
for n in ["Logistic regression", "Random forest"]:
    r = results[n]
    sens[("main (predict at first festival)", n)] = {"films (test)": len(y_te), "prevalence": y_te.mean(), "ROC-AUC": r["roc_auc"], "PR-AUC": r["pr_auc"]}
pd.DataFrame(sens).T.sort_index()
""")
nb.code("""
print(f90.to_string())
print("Offset-90 festival features (mean) vs offset-0:", d90.n_distinct_festivals.mean().round(3), "vs", d.n_distinct_festivals.mean().round(3))
""")

nb.md("""
## 9. Summary of results and interpretation

**Headline (test = first festival 2021 onward, 12,815 films, 15.2% reached US theatres within 12 months).**
- Every model beats the no-information baseline by a wide margin: ROC-AUC 0.84-0.86 and PR-AUC 0.51-0.57 versus a PR-AUC of 0.152 for the prevalence baseline (a 3.4-3.8x lift).
- The three strongest models are statistically indistinguishable: CatBoost (supplementary) 0.859 / 0.571, random forest 0.854 / 0.555 and **plain logistic regression 0.853 / 0.544** (ROC-AUC / PR-AUC; bootstrap intervals overlap). KNN (0.844 / 0.525) and the single decision tree (0.839 / 0.509) are a little worse. A simple, interpretable model is therefore enough; the course models do not need to be replaced by boosting.
- Performance is stable across test cohorts (yearly ROC-AUC 0.83-0.88 for logistic regression and random forest).

**Do festival features matter?** Adding festival information to metadata raises logistic ROC-AUC from 0.826 to 0.853 (+0.027, 95% CI [0.023, 0.032]) and PR-AUC from 0.488 to 0.544 (+0.057, CI [0.045, 0.070]) on identical test films. That is a clear but modest gain. Most of the signal comes from static metadata: in the random forest, shuffling original language (-0.115 PR-AUC), genres (-0.092) or runtime (-0.065) hurts most, followed by the number of major festivals (-0.022) and the first-festival-is-major flag (-0.018). Films screened at major festivals reach US theatres far more often (about 52% vs 15% in the EDA), but at the moment of the premiere the number of festivals is almost always 1, so there is little "circuit" information to exploit.

**Prediction at a later point.** Predicting at first festival + 90 days (sensitivity b) leaves ROC-AUC about the same (0.87) but the PR-AUC lift over prevalence rises from 3.6x to about 4.6x, because the circuit has begun to unfold and films already in US theatres are removed.

**Robustness.** Dropping the 818 positives whose US "theatrical" date falls 0-7 days after the festival (possible festival screenings recorded as theatrical) does not change conclusions (logistic ROC-AUC 0.865, random forest 0.866).

**Caveats.**
- *Calibration under drift:* the base rate fell from about 30% (train) to 13-15% (validation/test). Predicted probabilities average 0.18-0.20 on the test years versus 0.152 observed, so probabilities should be recalibrated before use and F1 at the validation-chosen threshold (about 0.53-0.54) is not a stable operating point. Rank metrics are the reliable comparison.
- *Negatives are "no recorded US release", not confirmed non-releases.* Language/runtime/genre availability also proxies for how well documented a film is, which relates to being recorded as released at all.
- *Collinear categories:* language and origin country are strongly related (e.g. Korean language with Korean origin have opposite-signed logistic coefficients), so individual coefficients should not be read in isolation; use the permutation importance and the grouped comparison above.
- Observational and predictive only: nothing here says that screening at a major festival *causes* a US release. We have no information on sales agents, cast, budget or buzz, which likely drive most of the remaining error.
""")
nb.write("notebooks/02_rq1_festival_us_release.ipynb")
