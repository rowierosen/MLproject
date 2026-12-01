"""Builds notebooks/04_rq3_release_strategy_clustering.ipynb"""
import sys
sys.path.insert(0, "tools")
from nbutil import NB

nb = NB()
nb.md("""
# 04 - RQ3: Distinct release strategies and their commercial outcomes

**Motivation.** Two films can both reach US theatres yet follow very different paths: a day-and-date worldwide release, a US-first release, a long festival-to-theatre
lag, or a late arrival after success elsewhere. If these paths form recognisable groups, distributors can compare like with like, and we can ask whether the *strategy* a film
followed is associated with how it performed commercially.

**Design**
- Unit: US-released films 2000-2024 with computable theatrical reach (from TMDb release events). Clustering is unsupervised, so no train/test split is needed; the scaler and PCA are fit on the clustering sample and never see outcomes.
- **Clustering inputs (strategy only):** theatrical reach (log number of countries with a theatrical date), simultaneity (share of those countries releasing within 30 days of the first), lag from the first theatrical release anywhere to the US, lag from the earliest recorded event (festival/premiere/any) to the US.
- **Distribution windows** (US theatrical -> digital) are recorded for only ~9% of films. Absence of a digital date is *unobserved*, not "no digital release", so it is **never imputed or set to 0**. Windows are analysed in a second clustering restricted to films where the date is observed.
- **Held-out outcomes (never used to cluster):** BOM domestic gross, opening gross, opening theatres, widest release, international/worldwide gross. They exist for a subset, so we report coverage per cluster and compare medians among films with the outcome observed.
- Method: standardise -> PCA (keep components for 90% of variance) -> K-means; k chosen by silhouette and bootstrap stability (adjusted Rand index): the smallest k >= 3 that is stable (ARI >= 0.8) and whose silhouette is within 0.01 of the best stable k. Silhouette on these discrete, zero-inflated features keeps creeping up with k, so a parsimony rule avoids over-splitting.

*Generated with AI assistance - see `docs/AI_DISCLOSURE.md`.*
""")

nb.code("""
import sys, warnings
sys.path.insert(0, "..")
warnings.filterwarnings("ignore")
import numpy as np, pandas as pd, matplotlib.pyplot as plt
from scipy.stats import kruskal
from sklearn.preprocessing import StandardScaler
from sklearn.decomposition import PCA
from sklearn.cluster import KMeans
from sklearn.metrics import silhouette_score, adjusted_rand_score
from src import datasets as D

SEED = 6021
pd.set_option("display.width", 200); pd.set_option("display.max_columns", 40); pd.set_option("display.float_format", "{:,.3f}".format)
plt.rcParams.update({"figure.figsize": (10, 4), "axes.grid": True, "grid.alpha": .3})

r, funnel = D.build_rq3()
assert not set(D.OUTCOMES) & set(D.CLUSTER_WINDOW), "an outcome leaked into the clustering features"
funnel
""")

nb.md("## 1. Data quality, missingness and feature distributions")
nb.code("""
feat_cols = D.CLUSTER_CORE + ["asinh_digital_window"]
avail = pd.DataFrame({"available %": r[feat_cols].notna().mean() * 100,
                      "median": r[feat_cols].median(), "share exactly 0 %": (r[feat_cols].eq(0).mean() * 100)})
print("Clustering feature availability among", f"{len(r):,}", "US-released films:"); avail
""")
nb.code("""
raw_cols = ["n_theatrical_countries", "share_within_30d", "lag_first_theatrical_to_us", "lag_any_to_us", "days_us_theatrical_to_digital"]
fig, ax = plt.subplots(1, 5, figsize=(21, 3.6))
for a, c in zip(ax, raw_cols):
    x = r[c].dropna(); x = x.clip(x.quantile(.01), x.quantile(.99)); x.hist(bins=50, ax=a); a.set_title(c, fontsize=9)
plt.tight_layout(); plt.show()
out_cov = pd.DataFrame({"films with value": [r[c].notna().sum() for c in D.OUTCOMES], "% of films": [r[c].notna().mean() * 100 for c in D.OUTCOMES]}, index=D.OUTCOMES)
print("Held-out outcome availability (BOM):"); out_cov
""")
nb.md("""
Lags are zero for most films (the US is the first or only recorded market), so we use `log1p` for lags and reach and `asinh(days/30)` for the signed digital window (digital can precede theatrical).
About a third of films have a single theatrical country; for those, simultaneity is 1 by definition and reach carries the information. Some dates are year-only placeholders (Jan 1), which adds noise to lags of a few days but not to the broad groupings.
Outcome availability is low (BOM covers ~40% of films, a domestic gross ~27%), so outcome comparisons are conditional on being observed.
""")

nb.md("## 2. Clustering pipeline (PCA + K-means)")
nb.code("""
def run_clustering(df, feats, ks=range(2, 9), var_target=0.90, n_stab=6):
    Z = StandardScaler().fit_transform(df[feats])
    pca = PCA(random_state=SEED).fit(Z)
    ncomp = int(np.searchsorted(np.cumsum(pca.explained_variance_ratio_), var_target) + 1)
    P = pca.transform(Z)[:, :ncomp]
    rng = np.random.default_rng(SEED)
    sidx = rng.choice(len(P), size=min(6000, len(P)), replace=False)
    rows = []
    for k in ks:
        km = KMeans(k, n_init=10, random_state=SEED).fit(P)
        sil = silhouette_score(P[sidx], km.labels_[sidx])
        aris = []
        for b in range(n_stab):      # stability: two K-means fits on different 70% subsamples, compared on all points
            ia, ib = (rng.choice(len(P), int(.7 * len(P)), replace=False) for _ in range(2))
            la = KMeans(k, n_init=3, random_state=b).fit(P[ia]).predict(P)
            lb = KMeans(k, n_init=3, random_state=100 + b).fit(P[ib]).predict(P)
            aris.append(adjusted_rand_score(la, lb))
        rows.append({"k": k, "inertia": km.inertia_, "silhouette": sil, "stability ARI": np.mean(aris)})
    diag = pd.DataFrame(rows).set_index("k")
    cand = diag[diag.index >= 3]
    stable = cand[cand["stability ARI"] >= 0.8]
    if len(stable):      # parsimony: smallest stable k whose silhouette is within 0.01 of the best stable k
        k_star = int(stable[stable["silhouette"] >= stable["silhouette"].max() - 0.01].index.min())
    else:
        k_star = int(cand["stability ARI"].idxmax())
    km = KMeans(k_star, n_init=20, random_state=SEED).fit(P)
    order = pd.Series(km.labels_).value_counts().index          # relabel so cluster 0 is the largest
    labels = pd.Series(km.labels_).map({old: new for new, old in enumerate(order)}).values
    return {"Z": Z, "pca": pca, "P": P, "ncomp": ncomp, "diag": diag, "k": k_star, "labels": labels, "feats": feats}


def plot_diag(res, title):
    fig, ax = plt.subplots(1, 4, figsize=(20, 3.8))
    ev = res["pca"].explained_variance_ratio_
    ax[0].bar(range(1, len(ev) + 1), ev); ax[0].plot(range(1, len(ev) + 1), np.cumsum(ev), "r-o"); ax[0].set_title(f"{title}: PCA explained variance (keep {res['ncomp']})")
    ax[1].plot(res["diag"].index, res["diag"].inertia, "o-"); ax[1].set_title("K-means inertia (elbow)"); ax[1].set_xlabel("k")
    ax[2].plot(res["diag"].index, res["diag"].silhouette, "o-"); ax[2].set_title("silhouette"); ax[2].set_xlabel("k")
    ax[3].plot(res["diag"].index, res["diag"]["stability ARI"], "o-"); ax[3].axhline(.8, color="k", ls=":"); ax[3].axvline(res["k"], color="r", ls="--"); ax[3].set_title("bootstrap stability (ARI)"); ax[3].set_xlabel("k")
    plt.tight_layout(); plt.show()
    load = pd.DataFrame(res["pca"].components_[:res["ncomp"]].T, index=res["feats"], columns=[f"PC{i+1}" for i in range(res["ncomp"])])
    return load, res["diag"]
""")

nb.md("""
### 2a. Core strategy clustering: timing + geographic reach (all US-released films)
""")
nb.code("""
core = run_clustering(r, D.CLUSTER_CORE)
load, diag = plot_diag(core, "core")
print("Chosen k =", core["k"], "(rule: smallest k >= 3 with stability ARI >= 0.8 whose silhouette is within 0.01 of the best stable k)")
print("PCA loadings:"); display(load); display(diag)
""")
nb.code("""
def profile(df, labels):
    x = df.assign(cluster=labels); g = x.groupby("cluster")
    out = pd.DataFrame({
        "films": g.size(), "share": g.size() / len(x),
        "countries (median)": g.n_theatrical_countries.median(),
        "released within 30d of first (mean share)": g.share_within_30d.mean(),
        "US trails first theatrical (median d)": g.lag_first_theatrical_to_us.median(),
        "US after earliest event (median d)": g.lag_any_to_us.median(),
        "US at/before first theatrical date (ties count)": g.us_first_theatrical.mean(),
        "festival recorded before US": g.festival_before_us.mean(),
        "US-origin": g.us_origin.mean(),
        "median release year": g.release_year.median(),
        "digital window observed": g.days_us_theatrical_to_digital.apply(lambda s: s.notna().mean()),
    })
    out["digital window median (d, observed only)"] = g.days_us_theatrical_to_digital.median()
    return out.T

core_profile = profile(r, core["labels"])
core_profile
""")
nb.md("""
**What is the "earliest recorded event"?** `lag_any_to_us` measures US theatrical minus the earliest release entry of *any* type in *any* country (festival, premiere, limited, digital, physical, TV). The table below shows
which type that earliest entry is, per cluster, so long lags are not misread as festival-to-theatre gaps.
""")
nb.code("""
from src import prep
ev = prep.load("events.csv", usecols=["tmdb_id", "type", "date"]); ev["date"] = prep.to_date(ev["date"]); ev = ev.dropna(subset=["date"])
ev = ev[ev.tmdb_id.isin(r.tmdb_id)]
first_type = ev.loc[ev.groupby("tmdb_id")["date"].idxmin()].set_index("tmdb_id")["type"].map({1: "premiere/festival", 2: "theatrical (limited)", 3: "theatrical", 4: "digital", 5: "physical", 6: "TV"})
x = r.assign(cluster=core["labels"], earliest_type=r.tmdb_id.map(first_type))
pd.crosstab(x.cluster, x.earliest_type, normalize="index").round(3)
""")
nb.code("""
fig, ax = plt.subplots(1, 3, figsize=(18, 4.8))
s = np.random.default_rng(SEED).choice(len(core["P"]), 8000, replace=False)
sc = ax[0].scatter(core["P"][s, 0], core["P"][s, 1], c=core["labels"][s], s=5, cmap="tab10", alpha=.5)
ax[0].set_xlabel("PC1"); ax[0].set_ylabel("PC2"); ax[0].set_title("PCA projection (8,000 random films)"); ax[0].legend(*sc.legend_elements(), title="cluster", fontsize=7)
z = pd.DataFrame(core["Z"], columns=D.CLUSTER_CORE).assign(cluster=core["labels"]).groupby("cluster").mean()
im = ax[1].imshow(z.values, cmap="RdBu_r", vmin=-2, vmax=2, aspect="auto"); ax[1].set_xticks(range(len(z.columns))); ax[1].set_xticklabels(z.columns, rotation=30, ha="right", fontsize=8)
ax[1].set_yticks(range(len(z))); ax[1].set_yticklabels([f"cluster {i}" for i in z.index]); ax[1].set_title("cluster centroids (standardized features)"); ax[1].grid(False); plt.colorbar(im, ax=ax[1])
bins = pd.cut(r.release_year, [1999, 2004, 2009, 2014, 2019, 2024], labels=["2000-04", "2005-09", "2010-14", "2015-19", "2020-24"])
pd.crosstab(bins, core["labels"], normalize="index").plot.bar(stacked=True, ax=ax[2], colormap="tab10"); ax[2].set_title("cluster mix by release period"); ax[2].set_xlabel("")
plt.tight_layout(); plt.show()
""")

nb.md("""
## 3. Commercial outcomes by cluster (held out)
Outcomes are merged **after** clustering. Because Box Office Mojo coverage differs by cluster, the table shows coverage first; medians use only films with the outcome observed (bootstrap 95% CI for the median domestic gross).
""")
nb.code("""
def outcomes(df, labels, n_boot=1000):
    x = df.assign(cluster=labels); rng = np.random.default_rng(SEED); rows = []
    for c, g in x.groupby("cluster"):
        dom = g.domestic_usd.dropna().values
        meds = [np.median(rng.choice(dom, len(dom))) for _ in range(n_boot)] if len(dom) > 5 else [np.nan]
        rows.append({"cluster": c, "films": len(g), "BOM page %": 100 * g.has_bom_page.mean(), "domestic gross observed %": 100 * g.domestic_usd.notna().mean(),
                     "films with gross": len(dom), "median domestic gross ($)": np.median(dom) if len(dom) else np.nan,
                     "95% CI median": f"[{np.nanpercentile(meds, 2.5):,.0f}, {np.nanpercentile(meds, 97.5):,.0f}]",
                     "median opening ($)": g.domestic_opening_usd.median(), "median opening theatres": g.opening_theaters.median(), "median widest release": g.widest_release.median(),
                     "median worldwide ($)": g.worldwide_usd.median()})
    tab = pd.DataFrame(rows).set_index("cluster")
    groups = [np.log1p(g.domestic_usd.dropna()) for _, g in x.groupby("cluster") if g.domestic_usd.notna().sum() > 5]
    H, p = kruskal(*groups); n = sum(len(g) for g in groups)
    return tab, {"Kruskal-Wallis H": H, "p-value": p, "epsilon^2 (effect size)": H / (n - 1), "films with gross": n}

core_out, core_test = outcomes(r, core["labels"])
print(core_test); core_out
""")
nb.code("""
x = r.assign(cluster=core["labels"])
fig, ax = plt.subplots(1, 3, figsize=(18, 4.5))
x.dropna(subset=["domestic_usd"]).assign(log_gross=lambda t: np.log10(t.domestic_usd)).boxplot(column="log_gross", by="cluster", ax=ax[0]); ax[0].set_title("log10 domestic gross (films with gross)"); plt.sca(ax[0]); plt.suptitle("")
cov = x.groupby("cluster").agg(bom=("has_bom_page", "mean"), gross=("domestic_usd", lambda s: s.notna().mean())); cov.plot.bar(ax=ax[1]); ax[1].set_title("outcome coverage by cluster (selection!)")
x.dropna(subset=["widest_release"]).assign(lw=lambda t: np.log10(t.widest_release)).boxplot(column="lw", by="cluster", ax=ax[2]); ax[2].set_title("log10 widest release (theatres)"); plt.sca(ax[2]); plt.suptitle("")
plt.tight_layout(); plt.show()
""")
nb.md("""
### Adjusting for obvious confounders
Clusters differ in era, US origin and festival history, so raw outcome gaps could reflect those. We regress log domestic gross on cluster dummies plus release year, US-origin and festival-before-US (films with a gross only) and bootstrap the cluster coefficients relative to cluster 0.
""")
nb.code("""
def adjusted(df, labels, n_boot=200):
    x = df.assign(cluster=labels).dropna(subset=["domestic_usd"]).copy()
    X = pd.get_dummies(x.cluster, prefix="cluster", drop_first=True).astype(float)
    X["release_year"] = (x.release_year - 2012) / 6.0; X["us_origin"] = x.us_origin.fillna(x.us_origin.median()); X["festival_before_us"] = x.festival_before_us.astype(float)
    X.insert(0, "const", 1.0); y = np.log1p(x.domestic_usd).values; A = X.values
    beta = np.linalg.lstsq(A, y, rcond=None)[0]; rng = np.random.default_rng(SEED)
    boots = np.array([np.linalg.lstsq(A[i], y[i], rcond=None)[0] for i in (rng.integers(0, len(y), len(y)) for _ in range(n_boot))])
    cl = [c for c in X.columns if c.startswith("cluster_")]; idx = [list(X.columns).index(c) for c in cl]
    raw = pd.Series(np.log1p(x.domestic_usd).groupby(x.cluster).median()).sub(np.log1p(x.domestic_usd)[x.cluster == 0].median())
    return pd.DataFrame({"adjusted diff vs cluster 0 (log gross)": beta[idx], "95% CI lo": np.percentile(boots[:, idx], 2.5, axis=0), "95% CI hi": np.percentile(boots[:, idx], 97.5, axis=0),
                         "raw median diff (log)": [raw[int(c.split('_')[1])] for c in cl]}, index=cl)

adjusted(r, core["labels"])
""")

nb.md("""
## 4. Distribution-window clustering (films with an observed US digital date)
Adds the US theatrical -> digital window as a clustering feature. Restricted to films where it is observed, which is a selected subset (documented, more recent, more commercial releases); results do **not** generalise to films with no recorded digital date.
""")
nb.code("""
rw = r.dropna(subset=["asinh_digital_window"]).reset_index(drop=True)
print(f"window sample: {len(rw):,} films ({len(rw) / len(r):.1%} of US-released); release years {rw.release_year.min()}-{rw.release_year.max()}")
win = run_clustering(rw, D.CLUSTER_WINDOW)
load_w, diag_w = plot_diag(win, "window")
print("Chosen k =", win["k"]); display(load_w); display(diag_w)
""")
nb.code("""
win_profile = profile(rw, win["labels"]); win_profile
""")
nb.code("""
win_out, win_test = outcomes(rw, win["labels"]); print(win_test); win_out
""")
nb.code("""
fig, ax = plt.subplots(1, 2, figsize=(13, 4.5))
s = np.random.default_rng(SEED).choice(len(win["P"]), min(4000, len(win["P"])), replace=False)
sc = ax[0].scatter(win["P"][s, 0], win["P"][s, 1], c=win["labels"][s], s=6, cmap="tab10", alpha=.6); ax[0].legend(*sc.legend_elements(), title="cluster", fontsize=7); ax[0].set_title("window clustering: PCA projection")
z = pd.DataFrame(win["Z"], columns=D.CLUSTER_WINDOW).assign(cluster=win["labels"]).groupby("cluster").mean()
im = ax[1].imshow(z.values, cmap="RdBu_r", vmin=-2, vmax=2, aspect="auto"); ax[1].set_xticks(range(len(z.columns))); ax[1].set_xticklabels(z.columns, rotation=30, ha="right", fontsize=8)
ax[1].set_yticks(range(len(z))); ax[1].set_yticklabels([f"cluster {i}" for i in z.index]); ax[1].grid(False); ax[1].set_title("centroids (standardized)"); plt.colorbar(im, ax=ax[1])
plt.tight_layout(); plt.show()
# how do the two solutions relate?
both = rw.assign(win_cluster=win["labels"]).merge(r.assign(core_cluster=core["labels"])[["tmdb_id", "core_cluster"]], on="tmdb_id")
print("Adjusted Rand index between core and window clusterings on the shared films: %.3f" % adjusted_rand_score(both.core_cluster, both.win_cluster))
pd.crosstab(both.core_cluster, both.win_cluster, normalize="index")
""")

nb.md("""
## 5. Summary and interpretation

**Do distinct strategies exist?** Yes, and they are stable. In the core clustering (47,007 US releases) k = 5 clusters are recovered almost identically across subsamples (stability ARI about 0.999) with silhouette about 0.71 (PCA keeps 3 of 4 components for 90% of variance; PC1 contrasts "simultaneous, no lag" with "lagging, spread out" releases). Reading the profile table:

| cluster | share | strategy (from timing / reach only) |
|---|---|---|
| 0 | 57.5% | **US-only / domestic**: one theatrical country, no lag, almost never a recorded festival |
| 1 | 15.3% | **Late US arrival after a foreign release**: ~4 countries, US trails the first theatrical release by a median of ~7 months, ~42% festival-recorded |
| 2 | 10.0% | **Small multi-country, US-first or tied**: ~3 countries, US at or near the first release, mostly US-origin |
| 3 | 9.6% | **Premiere/festival first, then US-only theatrical**: one theatrical country but the US date comes ~6 months after the earliest event, which is usually a premiere/festival (69%), 52% festival-recorded |
| 4 | 7.5% | **Wide international release**: median 25 countries, about half of them within 30 days of the first release, US at or near the first date (median gap 1 day) |

Clusters 0 and 3 look alike in reach and differ in timing; clusters 2 and 4 differ mostly in reach. The distribution-window clustering (4,452 films with an observed US digital date) finds five further patterns once the theatrical-to-digital gap is included, and agrees only partly with the core clustering (ARI about 0.65): day-and-date theatrical+digital after a festival premiere, US-first day-and-date digital, wide international with a ~7-week digital window, late US release after a foreign run with a fast (~2-week) digital window, and US-only releases with a very long (~16-month) digital window. These window patterns are for films with a recorded digital date only and do not generalise to the other 90%.

**Commercial outcomes by cluster (held out; never used to cluster).** Outcomes differ strongly (Kruskal-Wallis on log domestic gross H = 5,784, p ~ 0 (below floating-point precision), epsilon^2 = 0.45, a large effect). Among films with a gross observed, the median domestic gross is about $70k (cluster 0), $98k (1), $1.08M (2), $49k (3) and **$31.8M (4)**, with widest releases of ~13, 14, 148, 11 and 2,664 theatres. Adjusting for release year, US origin and a recorded festival (OLS on cluster dummies, bootstrap CIs) leaves the ordering intact: relative to cluster 0, cluster 4 +5.6 log points, cluster 2 +2.4, cluster 1 +1.0, cluster 3 +0.1. The festival-first, US-only strategy (3) does **not** outperform the US-only strategy (0) once covariates are held fixed, so a festival route by itself does not imply a larger US run.

**Interpretation.** The big commercial gap is between wide international releases and everything else; reach is effectively a proxy for the scale of distribution (release scale explains most gross variance in RQ2). We should therefore not claim a strategy *causes* higher grosses; films choose strategies partly because of their expected appeal.

**Caveats.**
- *Selection:* Box Office Mojo coverage differs sharply by cluster (a domestic gross is observed for 9% of cluster 0 but 92% of cluster 4). Medians use observed films only, and the observed films in sparsely covered clusters are likely the better performers, so gaps are probably **understated** for cluster 0.
- *Lag semantics:* `lag_any_to_us` uses the earliest entry of any type, which is a theatrical date for most films but a premiere/festival date for others (see the earliest-type table); a few year-only dates are Jan 1 placeholders.
- *Reach is recorded reach:* TMDb release entries are incomplete outside major markets, so the number of countries is a lower bound and depends on documentation.
- *Unsupervised results are descriptive:* K-means with discrete, zero-inflated features produces tight groups at the spikes (zero lags); cluster boundaries are conventions, though stability and the parsimony rule suggest the five-way structure is not an artefact of a particular seed.
""")
nb.write("notebooks/04_rq3_release_strategy_clustering.ipynb")
