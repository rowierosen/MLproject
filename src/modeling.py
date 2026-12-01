"""Small modelling helpers shared by the notebooks (chronological splits, preprocessing, metrics, bootstrap)."""
from __future__ import annotations

import re

import numpy as np
import pandas as pd
from sklearn.base import BaseEstimator, TransformerMixin
from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.metrics import (average_precision_score, brier_score_loss, f1_score, log_loss,
                             mean_absolute_error, mean_squared_error, r2_score, roc_auc_score)
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler


def chrono_split(df: pd.DataFrame, year_col: str, train_end: int, val_end: int):
    """Boolean masks (train, val, test) by calendar year: train <= train_end < val <= val_end < test."""
    y = df[year_col]
    return y <= train_end, (y > train_end) & (y <= val_end), y > val_end


class GenreBinarizer(BaseEstimator, TransformerMixin):
    """Multi-hot encode a '|'-delimited genre column. The vocabulary is learned on training rows only."""

    def __init__(self, min_count: int = 50):
        self.min_count = min_count

    def fit(self, X, y=None):
        s = pd.Series(np.asarray(X).ravel()).fillna("")
        counts = s.str.split("|").explode().replace("", np.nan).dropna().value_counts()
        self.vocab_ = sorted(counts[counts >= self.min_count].index)
        return self

    def transform(self, X):
        s = pd.Series(np.asarray(X).ravel()).fillna("")
        return np.column_stack([s.str.contains(rf"(?:^|\|){re.escape(g)}(?:$|\|)", regex=True).astype(float) for g in self.vocab_])

    def get_feature_names_out(self, input_features=None):
        return np.array([f"genre_{g}" for g in self.vocab_])


def make_preprocessor(num, cat, genre=None, scale=True, min_freq=50):
    """ColumnTransformer: median-impute (+ missing indicator) numerics, 'missing' category for categoricals,
    rare levels pooled, genres multi-hot. Everything is learned inside .fit(), so fit it on training rows only."""
    num_steps = [("impute", SimpleImputer(strategy="median", add_indicator=True))]
    if scale:
        num_steps.append(("scale", StandardScaler()))
    parts = [
        ("num", Pipeline(num_steps), list(num)),
        ("cat", Pipeline([("impute", SimpleImputer(strategy="constant", fill_value="missing")),
                          ("onehot", OneHotEncoder(handle_unknown="infrequent_if_exist", min_frequency=min_freq,
                                                   sparse_output=False))]), list(cat)),
    ]
    if genre:
        parts.append(("genre", GenreBinarizer(), [genre]))
    return ColumnTransformer(parts, sparse_threshold=0)


# ----------------------------------------------------------------------------- metrics
def cls_metrics(y, p, threshold=0.5) -> dict:
    p = np.clip(p, 1e-6, 1 - 1e-6)
    return {"roc_auc": roc_auc_score(y, p), "pr_auc": average_precision_score(y, p),
            "log_loss": log_loss(y, p), "brier": brier_score_loss(y, p),
            "f1@thr": f1_score(y, p >= threshold), "thr": threshold}


def best_f1_threshold(y, p) -> float:
    grid = np.linspace(0.05, 0.95, 91)
    return float(grid[np.argmax([f1_score(y, p >= t) for t in grid])])


def reg_metrics(y, pred) -> dict:
    return {"rmse": float(np.sqrt(mean_squared_error(y, pred))), "mae": mean_absolute_error(y, pred),
            "r2": r2_score(y, pred)}


def paired_bootstrap(err_a: np.ndarray, err_b: np.ndarray, stat=lambda e: np.sqrt(np.mean(e)), n=2000, seed=0):
    """Bootstrap the difference stat(err_a) - stat(err_b) over test rows (squared errors in, paired resampling)."""
    rng = np.random.default_rng(seed)
    idx = rng.integers(0, len(err_a), size=(n, len(err_a)))
    diffs = np.array([stat(err_a[i]) - stat(err_b[i]) for i in idx])
    return stat(err_a) - stat(err_b), np.percentile(diffs, [2.5, 97.5])
