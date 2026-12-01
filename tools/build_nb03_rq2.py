"""Builds notebooks/03_rq2_box_office_festival_value.ipynb"""
import sys
sys.path.insert(0, "tools")
from nbutil import NB

nb = NB()
nb.md("""
# 03 - RQ2: How much do festival features add when forecasting domestic box office?

**Motivation.** Festival selection is a quality/buzz signal available *before* a US release. If it carries information beyond ordinary film metadata
(genre, runtime, rating, language, country, season), it should lower out-of-time forecast error for domestic gross. We estimate that **incremental**
value by fitting the same models on nested feature sets and comparing them on the same, later, test films.

**Design**

| Item | Choice |
|---|---|
| Unit | US theatrical release 2000-2024 with a Box Office Mojo (BOM) domestic gross > 0, TMDb and BOM US dates agreeing within 30 days |
| Target | `log1p(domestic_usd)` (gross is extremely right-skewed; median ~$0.4M, 95th pct ~$100M); nominal dollars |
| Prediction time | day before US release: festival appearances must be dated **strictly before** the US theatrical date |
| Feature sets | **M0** metadata -> **M1** metadata + festival (the question). Supplementary: **S0** metadata + release scale -> **S1** + festival |
| Validation | chronological by release year: train <= 2017, validation 2018-2020 (tuning), test 2021-2024 |
| Incremental value | change in test RMSE / R2 between nested sets for each model, with paired bootstrap CIs, plus grouped permutation importance |

**Missing data.** Festival columns count *recorded* appearances; `any_festival = 0` means none recorded (coverage depends on TMDb release notes), so the indicator is part of the
feature set and the first-festival lag / best match score stay **missing** (imputed in-pipeline with an indicator) rather than 0. MPAA is "missing" for ~38% of films and is kept as its own level, not "Unrated".

**Selection caveat.** The sample is conditional on a *reported* BOM domestic gross (coverage rises from ~1% to ~77% across IMDb-vote quintiles, see EDA). Results describe BOM-reported releases, not all festival films.

*Generated with AI assistance - see `docs/AI_DISCLOSURE.md`.*
""")

nb.code("""
import sys, warnings
sys.path.insert(0, "..")
warnings.filterwarnings("ignore")
import numpy as np, pandas as pd, matplotlib.pyplot as plt
from sklearn.pipeline import Pipeline
from sklearn.model_selection import ParameterGrid
from sklearn.dummy import DummyRegressor
from sklearn.linear_model import LinearRegression, Ridge, Lasso
from sklearn.ensemble import RandomForestRegressor
from src import datasets as D, modeling as M, prep

SEED = 6021
pd.set_option("display.width", 180); pd.set_option("display.max_columns", 40); pd.set_option("display.float_format", "{:,.3f}".format)
plt.rcParams.update({"figure.figsize": (10, 4), "axes.grid": True, "grid.alpha": .3})

d, funnel = D.build_rq2()
funnel
""")

nb.md("## 1. Sample, split and descriptive views")
nb.code("""
tr, va, te = M.chrono_split(d, "release_year", train_end=2017, val_end=2020)
pd.DataFrame({"films": [tr.sum(), va.sum(), te.sum()],
              "with festival record": [d.any_festival[tr].sum(), d.any_festival[va].sum(), d.any_festival[te].sum()],
              "mean log gross": [d.y[tr].mean(), d.y[va].mean(), d.y[te].mean()],
              "median gross ($)": [d.domestic_usd[m].median() for m in (tr, va, te)]},
             index=["train (<= 2017)", "validation (2018-2020)", "test (2021-2024)"])
""")
nb.code("""
fig, ax = plt.subplots(1, 4, figsize=(20, 4))
d.y.hist(bins=50, ax=ax[0]); ax[0].set_title("log1p(domestic gross)")
d.groupby("release_year").y.median().plot(ax=ax[1], marker="o"); ax[1].set_title("median log gross by release year (2020 = COVID dip)")
d.boxplot(column="y", by="any_festival", ax=ax[2]); ax[2].set_title("log gross: no recorded festival (0) vs festival (1)"); plt.sca(ax[2]); plt.suptitle("")
sc = ax[3].scatter(d.log_widest_release, d.y, c=d.any_festival, s=4, cmap="coolwarm", alpha=.4)
ax[3].set_xlabel("log widest release (theatres)"); ax[3].set_ylabel("log gross"); ax[3].set_title("gross vs release scale (red = festival)")
plt.tight_layout(); plt.show()
g = d.groupby("any_festival").agg(films=("y", "size"), median_gross=("domestic_usd", "median"), median_widest=("log_widest_release", lambda s: np.expm1(s).median()), share_top5=("n_top5_festivals", lambda s: (s > 0).mean()))
g
""")
nb.md("""
Raw festival films gross **less** (smaller releases), so the festival indicator is confounded with release scale and distributor tier. A naive comparison would conclude festivals *hurt*; the nested models below
ask a better question: does festival information improve forecasts **given** the ordinary metadata?
""")

nb.md("""
## 2. Feature sets and leakage controls
- **M0** (traditional metadata): release year, release month, runtime, genres (multi-hot, vocabulary from training rows), original language, primary origin country, US-origin flag, MPAA rating, genres-missing flag.
- **M1** = M0 + festival features before release: any festival recorded, distinct festivals, major festivals, top-5 festivals, best match score, first-festival-is-major, months from first festival to US release.
- **S0/S1** (supplementary) add `log(opening theatres)` and `log(widest release)`. These are known only close to release, are driven by distributor confidence, and are near-deterministic of gross (Spearman 0.8-0.9 in the EDA), so they are kept out of the main comparison.
- **Excluded everywhere:** opening/weekly/international/worldwide gross, TMDb revenue, IMDb votes/ratings, TMDb popularity/votes (measured after release), distributors, awards, budget (<3% coverage).
""")
nb.code("""
BASE_NUM, CAT, GENRE = D.RQ2_BASE_NUM, D.RQ2_BASE_CAT, D.GENRE_COL
FEST, SCALE = D.RQ2_FEST_NUM, D.RQ2_SCALE_NUM
FSETS = {"M0 metadata": BASE_NUM, "M1 metadata + festival": BASE_NUM + FEST,
         "S0 metadata + scale": BASE_NUM + SCALE, "S1 metadata + festival + scale": BASE_NUM + FEST + SCALE}
BANNED = {"domestic_usd", "domestic_opening_usd", "international_usd", "worldwide_usd", "revenue_tmdb", "imdb_votes", "imdb_rating",
          "vote_count", "popularity", "budget_usd", "budget_tmdb", "distributor", "n_entries", "n_countries", "y"}
for k, v in FSETS.items():
    assert not BANNED & set(v + CAT + [GENRE]), k

# independent check: festival features only use appearances strictly before the US theatrical date
raw = prep.load_festivals().dropna(subset=["date"])
s = d[d.any_festival == 1].sample(300, random_state=SEED)[["tmdb_id", "us_theatrical", "n_fest_appearances"]]
r = raw[raw.tmdb_id.isin(s.tmdb_id)].merge(s[["tmdb_id", "us_theatrical"]], on="tmdb_id")
cnt = r[r.date < r.us_theatrical].groupby("tmdb_id").size().reindex(s.tmdb_id).values
assert (s.n_fest_appearances.values == cnt).all()
share_after = (r.date >= r.us_theatrical).mean()
print("cutoff check passed for 300 films; %.1f%% of their raw festival rows are dated on/after release and are correctly excluded" % (100 * share_after))
print("feature sizes:", {k: len(v) + len(CAT) + 1 for k, v in FSETS.items()})
""")

nb.md("""
## 3. Models and protocol
Baseline = training mean of the target. Course models: linear regression, Ridge, Lasso, random forest; CatBoost is supplementary.
Hyperparameters are tuned on validation RMSE (fit on train only); the chosen model is refit on train + validation and scored once on the 2021-2024 test years.
Scaling, imputation, one-hot encoding and the genre vocabulary are fit inside each pipeline on the fitting rows only.
""")
nb.code("""
def pipe(model, num, scale=True):
    return Pipeline([("pre", M.make_preprocessor(num, CAT, GENRE, scale=scale)), ("reg", model)])

def run_reg(factory, grid, num, scale=True):
    X, y = d[num + CAT + [GENRE]], d["y"]
    best = (np.inf, None)
    for params in ParameterGrid(grid):
        pred = pipe(factory(**params), num, scale).fit(X[tr], y[tr]).predict(X[va])
        rmse = M.reg_metrics(y[va], pred)["rmse"]
        if rmse < best[0]:
            best = (rmse, params)
    final = pipe(factory(**best[1]), num, scale).fit(X[tr | va], y[tr | va])
    pred = final.predict(X[te])
    return {"params": best[1], "val_rmse": best[0], "pred": pred, "model": final, **M.reg_metrics(y[te], pred)}

specs = {
    "Baseline: training mean": (DummyRegressor, {"strategy": ["mean"]}, True),
    "Linear regression": (LinearRegression, {"fit_intercept": [True]}, True),
    "Ridge": (Ridge, {"alpha": [0.1, 1, 10, 30, 100, 300, 1000]}, True),
    "Lasso": (lambda **k: Lasso(max_iter=20000, **k), {"alpha": [0.0003, 0.001, 0.003, 0.01, 0.03, 0.1]}, True),
    "Random forest": (lambda **k: RandomForestRegressor(n_estimators=300, n_jobs=-1, random_state=SEED, **k),
                      {"min_samples_leaf": [3, 10, 30], "max_features": [0.3, 0.6]}, False),
}
try:
    from catboost import CatBoostRegressor
    specs["CatBoost (supplementary)"] = (lambda **k: CatBoostRegressor(verbose=0, allow_writing_files=False, random_seed=SEED, thread_count=4, iterations=400, learning_rate=0.05, **k), {"depth": [4, 6]}, False)
except ImportError:
    print("catboost not installed - skipping the optional model")

res = {}
for fs_name, num in FSETS.items():
    for m_name, (f, g, sc) in specs.items():
        res[(m_name, fs_name)] = run_reg(f, g, num, sc)
y_te = d.y[te].values
print("fitted", len(res), "model x feature-set combinations; test films:", len(y_te))
""")

nb.md("## 4. Model comparison (test years 2021-2024)")
nb.code("""
rows = [{"model": m, "features": f, "RMSE": r["rmse"], "MAE": r["mae"], "R2": r["r2"], "val RMSE": r["val_rmse"], "params": r["params"]} for (m, f), r in res.items()]
tab = pd.DataFrame(rows)
print("Test RMSE on the log scale (lower is better):")
tab.pivot(index="model", columns="features", values="RMSE")[list(FSETS)].sort_values("M0 metadata")
""")
nb.code("""
print("Test R2:")
tab.pivot(index="model", columns="features", values="R2")[list(FSETS)].sort_values("M0 metadata", ascending=False)
""")
nb.code("""
tab[tab.features.isin(["M0 metadata", "M1 metadata + festival"])].sort_values(["features", "RMSE"]).set_index(["features", "model"])[["RMSE", "MAE", "R2", "val RMSE", "params"]]
""")

nb.md("""
## 5. Incremental predictive value of festival features
For each model, the squared test errors of the nested pair are compared on the *same* films. `delta RMSE` = RMSE(without festival) - RMSE(with festival); **positive means festival information helps**.
Intervals are 95% paired bootstrap CIs over test films (2,000 resamples).
""")
nb.code("""
def r2(y, e2): return 1 - e2.mean() / np.var(y)

pairs = [("M0 metadata", "M1 metadata + festival", "festival | metadata (main question)"),
         ("S0 metadata + scale", "S1 metadata + festival + scale", "festival | metadata + release scale (supplementary)")]
inc = []
for m in [k for k in specs if not k.startswith("Baseline")]:
    for a, b, label in pairs:
        ea, eb = (y_te - res[(m, a)]["pred"]) ** 2, (y_te - res[(m, b)]["pred"]) ** 2
        diff, (lo, hi) = M.paired_bootstrap(ea, eb, n=2000, seed=SEED)
        inc.append({"comparison": label, "model": m, "RMSE without": np.sqrt(ea.mean()), "RMSE with": np.sqrt(eb.mean()), "delta RMSE": diff,
                    "95% CI": f"[{lo:+.3f}, {hi:+.3f}]", "delta R2": r2(y_te, eb) - r2(y_te, ea), "significant": bool(lo > 0 or hi < 0)})
inc = pd.DataFrame(inc)
inc
""")
nb.code("""
fig, ax = plt.subplots(1, 2, figsize=(14, 4), sharey=True)
for a, (_, _, label) in zip(ax, pairs):
    s = inc[inc.comparison == label].reset_index(drop=True)
    lo = s["95% CI"].str.strip("[]").str.split(", ").str[0].astype(float); hi = s["95% CI"].str.strip("[]").str.split(", ").str[1].astype(float)
    a.errorbar(s["delta RMSE"], range(len(s)), xerr=[s["delta RMSE"] - lo, hi - s["delta RMSE"]], fmt="o", capsize=4)
    a.axvline(0, color="k", ls=":"); a.set_yticks(range(len(s))); a.set_yticklabels(s.model); a.set_title(label, fontsize=10); a.set_xlabel("delta RMSE (log scale); >0 = festival helps")
plt.tight_layout(); plt.show()
""")

nb.md("""
### Where does the signal come from?
Grouped permutation importance: shuffle a whole feature group in the test set (jointly, preserving within-group correlation) and measure how much RMSE rises. Compared on the M1 and S1 random forests and the M1 ridge.
""")
nb.code("""
def group_perm(model, X, y, cols, n=30, seed=SEED):
    rng = np.random.default_rng(seed); base = M.reg_metrics(y, model.predict(X))["rmse"]; out = []
    for _ in range(n):
        Xp = X.copy(); Xp[cols] = X[cols].values[rng.permutation(len(X))]
        out.append(M.reg_metrics(y, model.predict(Xp))["rmse"] - base)
    return np.mean(out), np.std(out)

groups = {"metadata": BASE_NUM + CAT + [GENRE], "festival": FEST, "release scale": SCALE}
rows = []
for (m, f) in [("Random forest", "M1 metadata + festival"), ("Ridge", "M1 metadata + festival"), ("Random forest", "S1 metadata + festival + scale")]:
    X = d.loc[te, FSETS[f] + CAT + [GENRE]]
    for g, cols in groups.items():
        cols = [c for c in cols if c in X.columns]
        if cols:
            mu, sd = group_perm(res[(m, f)]["model"], X, y_te, cols)
            rows.append({"model / feature set": f"{m} / {f}", "group shuffled": g, "RMSE increase": mu, "sd": sd})
pd.DataFrame(rows).pivot(index="model / feature set", columns="group shuffled", values="RMSE increase")
""")
nb.code("""
ridge = res[("Ridge", "M1 metadata + festival")]["model"]
names = [n.split("__", 1)[1] for n in ridge["pre"].get_feature_names_out()]
coef = pd.Series(ridge["reg"].coef_, index=names)
fcoef = coef[[n for n in names if any(n.startswith(f) or n == "missingindicator_" + f for f in FEST) or n.startswith("missingindicator_")]]
print("Ridge M1 (alpha=%s): coefficients on festival-related columns (log-gross per 1 SD, other metadata held fixed)" % res[("Ridge", "M1 metadata + festival")]["params"]["alpha"])
fcoef.sort_values().to_frame("coef")
""")

nb.md("### Does the festival effect differ by subgroup? (best M0 vs M1 model, test years)")
nb.code("""
best_m = tab[tab.features == "M1 metadata + festival"].sort_values("RMSE").iloc[0]["model"]
print("best M1 model by test RMSE:", best_m)
sub = d.loc[te].copy()
sub["e0"] = (y_te - res[(best_m, "M0 metadata")]["pred"]) ** 2; sub["e1"] = (y_te - res[(best_m, "M1 metadata + festival")]["pred"]) ** 2
sub["segment"] = np.select([sub.n_top5_festivals > 0, sub.any_festival == 1], ["top-5 festival", "other festival record"], "no festival record")
out = sub.groupby("segment").agg(films=("y", "size"), RMSE_M0=("e0", lambda e: np.sqrt(e.mean())), RMSE_M1=("e1", lambda e: np.sqrt(e.mean())), mean_log_gross=("y", "mean"))
out["delta RMSE"] = out.RMSE_M0 - out.RMSE_M1
out
""")
nb.code("""
fig, ax = plt.subplots(1, 3, figsize=(17, 4.5))
for a, f in zip(ax[:2], ["M0 metadata", "M1 metadata + festival"]):
    a.scatter(res[(best_m, f)]["pred"], y_te, s=5, alpha=.3, c=d.any_festival[te], cmap="coolwarm"); a.plot([8, 20], [8, 20], "k:")
    a.set_title(f"{best_m} - {f}\\nRMSE {res[(best_m, f)]['rmse']:.3f}, R2 {res[(best_m, f)]['r2']:.3f}"); a.set_xlabel("predicted log gross"); a.set_ylabel("actual")
dd = d.loc[te].assign(res0=y_te - res[(best_m, "M0 metadata")]["pred"], res1=y_te - res[(best_m, "M1 metadata + festival")]["pred"])
dd.groupby("release_year")[["res0", "res1"]].mean().plot.bar(ax=ax[2]); ax[2].set_title("mean residual by test year (log scale)"); ax[2].axhline(0, color="k")
plt.tight_layout(); plt.show()
""")

nb.md("""
## 6. Summary and interpretation

**Baseline difficulty.** Domestic gross is hard to forecast from pre-release metadata: the training-mean baseline has test RMSE 3.10 (log scale); the best metadata-only model (random forest, M0) reaches 2.04 and R2 0.56. An RMSE of about 2 on the log scale means typical forecasts are off by roughly a factor of 7, so these are screening-level models, not point forecasts.

**Incremental value of festival information (main question, M0 -> M1, test 2021-2024, 1,651 films).**

| model | RMSE M0 -> M1 | delta RMSE (95% CI) | delta R2 |
|---|---|---|---|
| Linear regression | 2.212 -> 2.179 | +0.033 [+0.018, +0.049] | +0.015 |
| Ridge | 2.192 -> 2.155 | +0.037 [+0.023, +0.051] | +0.017 |
| Lasso | 2.238 -> 2.225 | +0.013 [+0.006, +0.020] | +0.006 |
| Random forest | 2.038 -> 1.956 | +0.082 [+0.051, +0.113] | +0.035 |
| CatBoost (supplementary) | 2.125 -> 2.005 | +0.121 [+0.090, +0.152] | +0.053 |

Festival features help every model, and every interval excludes zero, but the gain is **modest in size**: about 0.015-0.017 R2 for the linear models and 0.035-0.053 for the tree ensembles, which can exploit interactions (festival x genre x rating). Grouped permutation importance agrees: shuffling the festival group raises random-forest RMSE by about 0.25, versus about 1.68 for the metadata group.

**Where the value is.** The gain is concentrated where festival films are: films with a top-5 festival (512 test films) improve by 0.18 RMSE and films with another festival record (370) by 0.15, while films with no festival record (769) barely change (0.01).

**Festival information is largely a proxy for release scale.** Once opening theatres / widest release are added (S0 -> S1) the gain disappears: delta RMSE is between -0.008 and -0.004 for all models with intervals including 0. Release scale alone lifts random-forest R2 from 0.56 to 0.87 (and CatBoost to 0.89). This pattern is consistent with festival status helping mainly by signalling how widely a film will be distributed. It is not proof of mechanism, and scale is only known close to release, so the M1 result is the relevant one for early forecasting (for example when a distributor is deciding on an acquisition or release plan).

**Caveats.**
- The sample is conditional on a reported Box Office Mojo domestic gross; festival films without a reported gross (most small releases) are absent, so the true value of festival information for the full population of festival films is unknown and the results should be read as "among BOM-reported US releases".
- `any_festival = 0` means no festival *recorded*, not a confirmed absence; coefficients on festival features in the linear models are small and some have counter-intuitive signs after controlling for other festival variables (collinearity between counts, flags and lag), so we interpret the group-level effect, not single coefficients.
- Gross is nominal (no inflation adjustment); release year partly absorbs this. 2020 (validation) is a COVID outlier. Test years 2021-2024 are also affected by the post-pandemic market.
- Budget, cast, director, distributor and marketing are not in the feature set, and likely explain much of the remaining variance.
""")
nb.write("notebooks/03_rq2_box_office_festival_value.ipynb")
