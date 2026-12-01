"""Shared loading / preprocessing helpers for the DS 6021 film-release project.

Keep this small: every notebook imports from here so that eligibility rules and
cleaning choices are defined in exactly one place.

Data location: ``$FILM_DATA_DIR`` or ``<repo>/data/csv`` (git-ignored; usually a
symlink to the read-only comp_ml_project snapshot). Nothing here writes to it.
"""
from __future__ import annotations

import os
from pathlib import Path

import numpy as np
import pandas as pd

REPO = Path(__file__).resolve().parents[1]
DATA_DIR = Path(os.environ.get("FILM_DATA_DIR", REPO / "data" / "csv"))

# Dates before this are treated as bad data (BOM/TMDb contain 1900-01-01-style placeholders).
MIN_VALID_DATE = pd.Timestamp("1900-01-02")
# Snapshot date of the dataset (docs/SNAPSHOT_INFO.txt in the source repo): anything later is "future".
SNAPSHOT = pd.Timestamp("2026-11-04")
# Films released within this many days of the snapshot are right-censored for "will it get a US release?"
CENSOR_DAYS = 365

MAJOR_FESTIVALS = [
    "Cannes", "Venice", "Berlin International", "Sundance", "Toronto International",
    "Telluride", "New York Film Festival", "Tribeca", "South by Southwest", "BFI London",
]

TOP5_FESTIVALS = ["Cannes", "Venice", "Berlin International", "Sundance", "Toronto International"]

TABLES = {
    "films": "films.csv",
    "summary": "film_summary.csv",
    "fest": "festival_appearances.csv",
    "bom": "box_office_summary.csv",
    "ratings": "ratings.csv",
    "awards": "awards.csv",
    "weekly": "weekly_domestic.csv",
}

FILMS_COLS = [
    "tmdb_id", "tconst", "title", "year_imdb", "release_date_tmdb", "title_type_imdb",
    "runtime_imdb", "genres_imdb", "original_language", "origin_country",
    "budget_tmdb", "revenue_tmdb", "popularity", "vote_count", "imdb_rating", "imdb_votes",
    "status",
]


def to_date(s: pd.Series) -> pd.Series:
    """Parse to datetime; invalid or implausible (<1900) values become NaT."""
    d = pd.to_datetime(s, errors="coerce")
    return d.where(d >= MIN_VALID_DATE)


def load(name: str, usecols=None, **kw) -> pd.DataFrame:
    return pd.read_csv(DATA_DIR / TABLES.get(name, name), usecols=usecols, low_memory=False, **kw)


def load_films() -> pd.DataFrame:
    df = load("films", usecols=FILMS_COLS)
    df["release_date_tmdb"] = to_date(df["release_date_tmdb"])
    return df


def load_summary() -> pd.DataFrame:
    df = load("summary")
    for c in ["earliest_any", "first_festival_date", "first_theatrical", "us_premiere",
              "us_theatrical", "us_digital", "us_physical"]:
        df[c] = to_date(df[c])
    return df


def load_festivals() -> pd.DataFrame:
    df = load("fest")
    df["date"] = to_date(df["date"])
    df["is_major"] = df["fest_label"].str.contains("|".join(MAJOR_FESTIVALS), case=False, na=False)
    df["is_top5"] = df["fest_label"].str.contains("|".join(TOP5_FESTIVALS), case=False, na=False)
    return df


def load_bom() -> pd.DataFrame:
    """BOM summary, only rows that identify a film. NOTE: 'none' rows (no BOM page)
    have blank tmdb_id, so 'not on BOM' cannot be told apart from 'not scraped'."""
    df = load("bom")
    df = df[df["status"].eq("ok") & df["tmdb_id"].notna()].copy()
    df["tmdb_id"] = df["tmdb_id"].astype(int)
    for c in ["domestic_release_date", "earliest_release_date"]:
        df[c] = to_date(df[c])
    return df


def festival_features(fest: pd.DataFrame, asof: pd.Series | None = None, inclusive: bool = False) -> pd.DataFrame:
    """One row per film from festival appearances.

    ``asof`` (index=tmdb_id, values=Timestamp) drops appearances dated on/after the cutoff
    (e.g. the US theatrical date) so features never look past the prediction point.
    """
    f = fest
    if asof is not None:
        f = f.merge(asof.rename("cutoff"), left_on="tmdb_id", right_index=True, how="left")
        keep = (f["date"] <= f["cutoff"]) if inclusive else (f["date"] < f["cutoff"])
        f = f[f["cutoff"].isna() | keep]
    f = f.sort_values(["tmdb_id", "date", "best_score"], ascending=[True, True, False])
    g = f.groupby("tmdb_id")
    out = pd.DataFrame({
        "n_fest_appearances": g.size(),
        "n_distinct_festivals": g["fest_qid"].nunique(),
        "n_major_festivals": f[f["is_major"]].groupby("tmdb_id")["fest_qid"].nunique(),
        "first_festival_date": g["date"].min(),
        "last_festival_date": g["date"].max(),
        "best_match_score": g["best_score"].max(),
        "n_top5_festivals": f[f["is_top5"]].groupby("tmdb_id")["fest_qid"].nunique(),
        "first_festival_label": g["fest_label"].first(),
        "first_festival_is_major": g["is_major"].first().astype(int),
    })
    out["n_top5_festivals"] = out["n_top5_festivals"].fillna(0).astype(int)
    out["n_major_festivals"] = out["n_major_festivals"].fillna(0).astype(int)
    out["any_major_festival"] = (out["n_major_festivals"] > 0).astype(int)
    return out.reset_index()


def days_between(a: pd.Series, b: pd.Series) -> pd.Series:
    return (b - a).dt.days


def explode_genres(s: pd.Series, sep: str = "|") -> pd.DataFrame:
    """Multi-hot encode a delimited genre column."""
    return s.fillna("").str.get_dummies(sep=sep).add_prefix("genre_")


def log1p_usd(s: pd.Series) -> pd.Series:
    return np.log1p(s.clip(lower=0))
