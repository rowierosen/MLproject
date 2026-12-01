"""Smoke tests for src/prep.py using tiny synthetic frames (no restricted data needed)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import pandas as pd
from src import prep


def test_to_date_drops_placeholders():
    s = pd.Series(["2020-01-05", "1800-01-01", "not a date", None])
    out = prep.to_date(s)
    assert out.notna().tolist() == [True, False, False, False]


def _fest():
    return pd.DataFrame({
        "tmdb_id": [1, 1, 1, 2],
        "fest_qid": ["a", "b", "a", "c"],
        "fest_label": ["Cannes Film Festival", "Small Fest", "Cannes Film Festival", "Small Fest"],
        "date": pd.to_datetime(["2019-05-01", "2019-06-01", "2021-05-01", "2019-01-01"]),
        "best_score": [88, 80, 88, 80],
    }).assign(is_major=lambda d: d.fest_label.str.contains("Cannes"),
              is_top5=lambda d: d.fest_label.str.contains("Cannes"))


def test_festival_features_cutoff_blocks_lookahead():
    asof = pd.Series(pd.to_datetime(["2020-01-01", "2018-01-01"]), index=[1, 2])
    out = prep.festival_features(_fest(), asof=asof).set_index("tmdb_id")
    assert out.loc[1, "n_fest_appearances"] == 2          # 2021 appearance dropped
    assert 2 not in out.index                              # only appearance is after cutoff
    assert out.loc[1, "any_major_festival"] == 1


def test_festival_features_one_row_per_film():
    out = prep.festival_features(_fest())
    assert out.tmdb_id.is_unique


def test_explode_genres_pipe():
    g = prep.explode_genres(pd.Series(["Drama|Comedy", None]))
    assert g.loc[0, "genre_Drama"] == 1 and g.loc[1].sum() == 0
