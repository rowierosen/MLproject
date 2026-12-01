"""Dataset builders for the three research notebooks.

Each builder returns ``(dataframe, funnel)`` where ``funnel`` is a DataFrame of sample sizes after each
eligibility step, so notebooks can show exactly who is in the sample. Rationale for every rule is in
docs/LEAKAGE_AND_DESIGN.md. Missing values are left as NaN here; imputation happens inside model pipelines
(fit on training rows only). Explicit indicator columns (``genres_missing``, ``any_festival`` ...) keep
"not recorded" distinct from a real zero.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from . import prep

DAY = pd.Timedelta(days=1)

# ---- feature groups (column names produced by the builders) ----
STATIC_NUM = ["runtime_imdb", "genres_missing", "us_origin"]
STATIC_CAT = ["original_language", "origin_primary"]
GENRE_COL = "genres_imdb"

RQ1_FEST_NUM = ["n_fest_appearances", "n_distinct_festivals", "n_major_festivals", "n_top5_festivals",
                "best_match_score", "first_festival_is_major"]

RQ2_FEST_NUM = ["any_festival", "n_distinct_festivals", "n_major_festivals", "n_top5_festivals",
                "best_match_score", "first_festival_is_major", "months_fest_to_release"]
RQ2_BASE_NUM = STATIC_NUM + ["release_year"]
RQ2_BASE_CAT = STATIC_CAT + ["mpaa", "release_month"]
RQ2_SCALE_NUM = ["log_opening_theaters", "log_widest_release"]


def _spine() -> pd.DataFrame:
    """One row per film: metadata (films.csv) + release summary (film_summary.csv)."""
    films = prep.load_films()
    # whole-record festival/count columns are dropped: they collide with the as-of features built below and
    # n_countries / n_entries / n_festivals include the US release itself (see docs/LEAKAGE_AND_DESIGN.md)
    summ = prep.load_summary().drop(columns=["title", "status", "tconsts", "first_festival_date", "first_festival_qid",
                                             "first_festival_label", "n_festivals", "n_countries", "n_entries"])
    sp = films.merge(summ, on="tmdb_id", how="left", validate="1:1")
    assert len(sp) == len(films)
    countries = sp["origin_country"].str.split("|")
    # NaN (not 0) when the origin country is not recorded
    sp["us_origin"] = np.where(sp["origin_country"].isna(), np.nan, countries.map(lambda c: float("US" in c) if isinstance(c, list) else np.nan))
    sp["origin_primary"] = countries.str[0]
    sp["genres_missing"] = sp[GENRE_COL].isna().astype(int)
    return sp


def _funnel(steps) -> pd.DataFrame:
    return pd.DataFrame(steps, columns=["step", "films"]).set_index("step")


# --------------------------------------------------------------------------------------------------
# RQ1 - will a festival film get a US theatrical release within `horizon_days` of its first festival?
# --------------------------------------------------------------------------------------------------
def build_rq1(offset_days: int = 0, horizon_days: int = 365):
    """Prediction time t = first festival date + ``offset_days``.

    * eligible: first festival in [2000-01-01, snapshot - horizon] (so every film has a full, observable window)
      and NOT already in US theatres before t (that is known at t).
    * label y = 1 if a US theatrical date is recorded on/before first festival + horizon, else 0.
      y = 0 means "no US theatrical release *recorded*" (TMDb/Box Office Mojo), not a confirmed negative.
    * festival features use only appearances dated on/before t.
    """
    sp, fest = _spine(), prep.load_festivals().dropna(subset=["date"])
    steps = []
    first = fest.groupby("tmdb_id")["date"].min().rename("index_date")
    d = sp.merge(first, left_on="tmdb_id", right_index=True, how="inner")
    steps.append(("festival films with a valid festival date", len(d)))
    last_ok = prep.SNAPSHOT - pd.Timedelta(days=horizon_days)
    d = d[d["index_date"].between("2000-01-01", last_ok)].copy()
    steps.append((f"first festival in [2000-01-01, {last_ok.date()}] (full {horizon_days}d window observable)", len(d)))
    d["t"] = d["index_date"] + pd.Timedelta(days=offset_days)
    already = d["us_theatrical"].notna() & (d["us_theatrical"] < d["t"])
    d = d[~already].copy()
    steps.append((f"drop already in US theatres before t ({already.sum():,})", len(d)))
    d["y"] = (d["us_theatrical"].notna() & (d["us_theatrical"] <= d["index_date"] + pd.Timedelta(days=horizon_days))).astype(int)
    d["days_to_us"] = (d["us_theatrical"] - d["index_date"]).dt.days
    d["near_festival_release"] = (d["y"].eq(1) & d["days_to_us"].between(0, 7)).astype(int)
    ff = prep.festival_features(fest, asof=d.set_index("tmdb_id")["t"], inclusive=True)
    d = d.merge(ff.drop(columns=["first_festival_date", "last_festival_date", "first_festival_label"]),
                on="tmdb_id", how="left", validate="1:1")
    d["index_year"] = d["index_date"].dt.year
    keep = (["tmdb_id", "title", "index_date", "index_year", "y", "days_to_us", "near_festival_release", GENRE_COL]
            + STATIC_NUM + STATIC_CAT + RQ1_FEST_NUM)
    return d[keep].reset_index(drop=True), _funnel(steps)


# --------------------------------------------------------------------------------------------------
# RQ2 - domestic box office from metadata (+ festival information, + release scale)
# --------------------------------------------------------------------------------------------------
def build_rq2(date_tol_days: int = 30):
    """US releases 2000-2024 with a positive Box Office Mojo domestic gross.

    Festival features use appearances strictly before the US theatrical date. ``any_festival`` = 1 means a
    festival appearance is recorded; 0 means none *recorded* (coverage depends on TMDb release notes).
    """
    sp, fest, bom = _spine(), prep.load_festivals().dropna(subset=["date"]), prep.load_bom()
    steps = []
    cols = ["tmdb_id", "domestic_usd", "domestic_release_date", "mpaa", "opening_theaters", "widest_release"]
    d = sp.merge(bom[cols], on="tmdb_id", how="inner", validate="1:1")
    steps.append(("films with a Box Office Mojo page", len(d)))
    d = d[d["domestic_usd"] > 0]
    steps.append(("domestic gross observed and > 0", len(d)))
    d = d[d["us_theatrical"].dt.year.between(2000, 2024)]
    steps.append(("US theatrical date in 2000-2024", len(d)))
    gap = (d["us_theatrical"] - d["domestic_release_date"]).dt.days.abs()
    d = d[gap.le(date_tol_days)].copy()
    steps.append((f"TMDb and BOM US dates agree (<= {date_tol_days} d)", len(d)))

    ff = prep.festival_features(fest, asof=d.set_index("tmdb_id")["us_theatrical"], inclusive=False)
    d = d.merge(ff, on="tmdb_id", how="left", validate="1:1")
    d["any_festival"] = d["n_fest_appearances"].notna().astype(int)
    for c in ["n_distinct_festivals", "n_major_festivals", "n_top5_festivals", "first_festival_is_major"]:
        d[c] = d[c].fillna(0).astype(int)          # count of RECORDED appearances; any_festival keeps the distinction
    d["months_fest_to_release"] = (d["us_theatrical"] - d["first_festival_date"]).dt.days / 30.44   # NaN if none
    d["release_year"] = d["us_theatrical"].dt.year
    d["release_month"] = d["us_theatrical"].dt.month.astype(str)
    d["log_opening_theaters"] = np.log1p(d["opening_theaters"])
    d["log_widest_release"] = np.log1p(d["widest_release"])
    d["y"] = prep.log1p_usd(d["domestic_usd"])
    steps.append(("  of which: >= 1 festival recorded before US release", int(d["any_festival"].sum())))
    steps.append(("  of which: >= 1 top-5 festival", int((d["n_top5_festivals"] > 0).sum())))
    keep = (["tmdb_id", "title", "us_theatrical", "release_year", "y", "domestic_usd", GENRE_COL]
            + RQ2_BASE_NUM[:-1] + STATIC_CAT + ["mpaa", "release_month", "release_year"]
            + RQ2_FEST_NUM + RQ2_SCALE_NUM + ["n_fest_appearances"])   # last one is for audit checks, not a model feature
    keep = list(dict.fromkeys(keep))
    return d[keep].reset_index(drop=True), _funnel(steps)


# --------------------------------------------------------------------------------------------------
# RQ3 - release strategies (clustering features exclude every commercial outcome)
# --------------------------------------------------------------------------------------------------
def theatrical_reach() -> pd.DataFrame:
    """Per film from TMDb release events (type 2/3 = theatrical): countries reached and how simultaneous."""
    ev = prep.load("events.csv", usecols=["tmdb_id", "country", "type", "date"])
    ev = ev[ev["type"].isin([2, 3])].copy()
    ev["date"] = prep.to_date(ev["date"])
    ev = ev.dropna(subset=["date", "country"])
    by_country = ev.groupby(["tmdb_id", "country"], as_index=False)["date"].min()
    first = by_country.groupby("tmdb_id")["date"].transform("min")
    by_country["within_30d"] = (by_country["date"] - first).dt.days <= 30
    g = by_country.groupby("tmdb_id")
    return pd.DataFrame({"n_theatrical_countries": g.size(), "share_within_30d": g["within_30d"].mean()}).reset_index()


def build_rq3():
    """US-released films 2000-2024. Returns strategy features, profile variables, and held-out outcomes.

    Strategy features (clustering inputs): log reach, simultaneity, lag from first theatrical anywhere to the US,
    lag from earliest recorded event (festival/premiere/any) to the US; digital window (subset only).
    Outcomes (domestic/opening/worldwide gross, theatres) are merged for post-hoc comparison only.
    """
    sp = _spine()
    steps = []
    d = sp[sp["us_theatrical"].dt.year.between(2000, 2024)].copy()
    steps.append(("US theatrical date recorded, 2000-2024", len(d)))
    d = d.merge(theatrical_reach(), on="tmdb_id", how="left", validate="1:1")
    d = d.dropna(subset=["n_theatrical_countries", "first_theatrical", "earliest_any"])
    steps.append(("theatrical reach computable from TMDb events", len(d)))
    bad = (d["us_theatrical"] < d["earliest_any"]) | (d["us_theatrical"] < d["first_theatrical"])
    d = d[~bad].copy()
    steps.append((f"drop impossible date order, US before earliest recorded date ({bad.sum():,})", len(d)))

    d["lag_first_theatrical_to_us"] = (d["us_theatrical"] - d["first_theatrical"]).dt.days
    d["lag_any_to_us"] = (d["us_theatrical"] - d["earliest_any"]).dt.days
    d["log_reach"] = np.log1p(d["n_theatrical_countries"])
    d["log_lag_first_theatrical_to_us"] = np.log1p(d["lag_first_theatrical_to_us"])
    d["log_lag_any_to_us"] = np.log1p(d["lag_any_to_us"])
    # digital window is signed (digital can precede theatrical); asinh keeps the sign and tames the tail
    d["days_us_theatrical_to_digital"] = (d["us_digital"] - d["us_theatrical"]).dt.days
    d["asinh_digital_window"] = np.arcsinh(d["days_us_theatrical_to_digital"] / 30.0)
    d["us_first_theatrical"] = (d["us_theatrical"] <= d["first_theatrical"]).astype(int)   # US date equals the earliest theatrical date anywhere (ties count)

    fest = prep.load_festivals().dropna(subset=["date"])
    ff = prep.festival_features(fest, asof=d.set_index("tmdb_id")["us_theatrical"], inclusive=False)[["tmdb_id", "n_distinct_festivals", "n_top5_festivals"]]
    d = d.merge(ff, on="tmdb_id", how="left", validate="1:1")
    d["festival_before_us"] = d["n_distinct_festivals"].notna().astype(int)     # recorded festival before US release
    d["release_year"] = d["us_theatrical"].dt.year

    bom = prep.load_bom()[["tmdb_id", "domestic_usd", "domestic_opening_usd", "opening_theaters", "widest_release",
                           "international_usd", "worldwide_usd"]]
    d = d.merge(bom, on="tmdb_id", how="left", validate="1:1")
    d["has_bom_page"] = d["tmdb_id"].isin(prep.load_bom()["tmdb_id"]).astype(int)
    return d.reset_index(drop=True), _funnel(steps)


CLUSTER_CORE = ["log_reach", "share_within_30d", "log_lag_first_theatrical_to_us", "log_lag_any_to_us"]
CLUSTER_WINDOW = CLUSTER_CORE + ["asinh_digital_window"]
OUTCOMES = ["domestic_usd", "domestic_opening_usd", "international_usd", "worldwide_usd", "opening_theaters", "widest_release"]
