"""Expected-goals (xG) model: train, persist, score.

A deliberately *simple and explainable* model: standardised logistic
regression on a handful of shot features (distance, angle, header, under
pressure, first-time, follows a key pass, penalty). Logistic regression keeps
the model interpretable -- each coefficient has a clear sign and meaning -- and
is the classic baseline xG approach.

Outputs:
* ``models/xg_model.joblib``     -- the fitted sklearn Pipeline (scaler + LR)
* ``models/xg_model_metadata.json`` -- features, coefficients, eval metrics
* ``curated.shots_xg``           -- every shot scored, our xG beside StatsBomb's
* ``curated.player_xg_summary``  -- per-player goals vs xG (over/under-performers)
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import brier_score_loss, log_loss, roc_auc_score
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from common import db, warehouse
from common.logging_utils import get_logger, log_event, new_run_id
from common.warehouse import stage_metrics
from curate.features import FEATURE_COLUMNS, build_shot_features

MODEL_DIR = Path(__file__).resolve().parent.parent / "models"
MODEL_PATH = MODEL_DIR / "xg_model.joblib"
META_PATH = MODEL_DIR / "xg_model_metadata.json"

# Below this many shots (or with only one outcome class) we can't responsibly
# hold out a test set; we still fit the model but report no holdout metrics.
MIN_SHOTS_FOR_EVAL = 200


def _load_shots() -> pd.DataFrame:
    return db.read_sql(
        """
        SELECT s.event_id, s.match_id, s.team_id, t.team_name,
               s.player_id, p.player_name, s.minute, s.x, s.y,
               s.body_part, s.shot_type, s.outcome, s.is_goal,
               s.first_time, s.under_pressure, s.follows_key_pass, s.open_play,
               s.statsbomb_xg
        FROM structured.shots s
        LEFT JOIN structured.teams t ON t.team_id = s.team_id
        LEFT JOIN structured.players p ON p.player_id = s.player_id
        ORDER BY s.event_id
        """
    )


def _build_pipeline() -> Pipeline:
    return Pipeline([
        ("scaler", StandardScaler()),
        ("lr", LogisticRegression(max_iter=1000, C=1.0)),
    ])


def train_and_score(run_id: str | None = None) -> dict:
    run_id = run_id or new_run_id()
    log = get_logger("curate.xg", run_id)
    warehouse.bootstrap()
    MODEL_DIR.mkdir(exist_ok=True)

    with stage_metrics(run_id, "curate_xg") as metric:
        raw = _load_shots()
        metric.rows_in = len(raw)
        feats = build_shot_features(raw)
        dropped = len(raw) - len(feats)
        if feats.empty:
            raise ValueError("No shots with location available to train/score xG.")

        X = feats[FEATURE_COLUMNS].astype(float)
        y = feats["is_goal"].astype(int)
        n_goals = int(y.sum())
        log_event(log, "loaded shots", n_shots=len(raw), n_with_location=len(feats),
                  dropped_no_location=dropped, n_goals=n_goals)

        if y.nunique() < 2:
            raise ValueError(
                "Shots contain a single outcome class; cannot train xG. "
                "Ingest/transform more matches first."
            )

        metrics: dict = {}
        pipe = _build_pipeline()
        if len(feats) >= MIN_SHOTS_FOR_EVAL:
            X_tr, X_te, y_tr, y_te = train_test_split(
                X, y, test_size=0.25, random_state=42, stratify=y
            )
            pipe.fit(X_tr, y_tr)
            proba_te = pipe.predict_proba(X_te)[:, 1]
            metrics = {
                "holdout_n": int(len(y_te)),
                "roc_auc": round(float(roc_auc_score(y_te, proba_te)), 4),
                "log_loss": round(float(log_loss(y_te, proba_te)), 4),
                "brier": round(float(brier_score_loss(y_te, proba_te)), 4),
            }
            log_event(log, "holdout evaluation", **metrics)
        else:
            log_event(log, "dataset too small for holdout eval; fitting on all data",
                      n_shots=len(feats))

        # Final fit on all shots for scoring + persistence.
        pipe.fit(X, y)
        feats = feats.copy()
        feats["model_xg"] = pipe.predict_proba(X)[:, 1]

        # Calibration vs reality and vs StatsBomb's own xG.
        sb = feats["statsbomb_xg"].dropna()
        calibration = {
            "actual_goals": n_goals,
            "sum_model_xg": round(float(feats["model_xg"].sum()), 2),
            "sum_statsbomb_xg": round(float(feats["statsbomb_xg"].sum(skipna=True)), 2),
        }
        if len(sb) > 1:
            corr = float(np.corrcoef(
                feats.loc[sb.index, "model_xg"], feats.loc[sb.index, "statsbomb_xg"]
            )[0, 1])
            calibration["corr_with_statsbomb_xg"] = round(corr, 4)
        log_event(log, "calibration", **calibration)

        # ---- persist model + explainable metadata ----
        coeffs = dict(zip(FEATURE_COLUMNS,
                          [round(float(c), 4) for c in pipe.named_steps["lr"].coef_[0]]))
        metadata = {
            "trained_at": datetime.now(timezone.utc).isoformat(),
            "run_id": run_id,
            "model": "StandardScaler + LogisticRegression",
            "feature_columns": FEATURE_COLUMNS,
            "n_shots": int(len(feats)),
            "n_goals": n_goals,
            "coefficients": coeffs,
            "intercept": round(float(pipe.named_steps["lr"].intercept_[0]), 4),
            "holdout_metrics": metrics,
            "calibration": calibration,
        }
        joblib.dump(pipe, MODEL_PATH)
        META_PATH.write_text(json.dumps(metadata, indent=2))
        log_event(log, "model persisted", path=str(MODEL_PATH), coefficients=coeffs)

        _write_curated(feats)
        metric.rows_out = len(feats)
        metric.detail = {"metrics": metrics, "calibration": calibration,
                         "dropped_no_location": dropped}

    log_event(log, "xG curate complete", n_scored=len(feats), **calibration)
    return metadata


def _write_curated(feats: pd.DataFrame) -> None:
    out = feats[[
        "event_id", "match_id", "team_id", "team_name", "player_id", "player_name",
        "minute", "x", "y", "distance", "angle", "is_header", "body_part",
        "open_play", "first_time", "under_pressure", "follows_key_pass",
        "is_goal", "statsbomb_xg", "model_xg",
    ]].copy()
    # Cast the int-coded boolean features back to real booleans for storage.
    for c in ["is_header", "first_time", "under_pressure", "follows_key_pass"]:
        out[c] = out[c].astype(bool)
    db.execute("TRUNCATE curated.shots_xg")
    db.write_df(out, "shots_xg", schema="curated", if_exists="append")

    summary = (
        feats.groupby(["player_id", "player_name", "team_name"], dropna=True)
        .agg(shots=("event_id", "count"),
             goals=("is_goal", "sum"),
             sum_model_xg=("model_xg", "sum"),
             sum_statsbomb_xg=("statsbomb_xg", "sum"))
        .reset_index()
    )
    summary["goals"] = summary["goals"].astype(int)
    summary["goals_minus_model_xg"] = summary["goals"] - summary["sum_model_xg"]
    db.execute("TRUNCATE curated.player_xg_summary")
    db.write_df(summary, "player_xg_summary", schema="curated", if_exists="append")


def main() -> None:
    ap = argparse.ArgumentParser(description="Train + persist xG model and score all shots.")
    ap.add_argument("--run-id", default=None)
    ap.parse_args()
    train_and_score()


if __name__ == "__main__":
    main()
