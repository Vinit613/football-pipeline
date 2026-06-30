"""Pressing / pressure-intensity metric per team per match.

Two complementary views, both stored in curated.pressing:

1. **Pressure events** (StatsBomb logs an explicit ``Pressure`` event):
   total pressures, how many occur in the opponent half (x > 60), the share
   that are high up the pitch, and pressures normalised per 90 minutes.

2. **PPDA** (passes allowed per defensive action) -- the standard pressing
   metric: how many passes the opponent completes per defensive action we make
   in the pressing zone. *Lower PPDA = more aggressive pressing.*

PPDA zone definition (Opta-style, frame-consistent): StatsBomb records each
acting team attacking towards x=120, so we count a team's defensive actions
(Duel/Interception/Foul Committed/Block) in the front 60% of the pitch
(x > 48 = 40% line) and divide the *opponent's* passes made in that same
physical zone (opponent-frame x < 72) by them.
"""
from __future__ import annotations

import argparse

import numpy as np
import pandas as pd

from common import db, warehouse
from common.logging_utils import get_logger, log_event, new_run_id
from common.warehouse import stage_metrics

HALFWAY = 60.0          # centre line on the 120-long pitch
PRESS_LINE = 48.0       # 40% line (own goal at x=0) -> defensive-action zone
OPP_PASS_LINE = 72.0    # 120 - 48: opponent-frame boundary of the same zone
DEF_ACTION_TYPES = ("Duel", "Interception", "Foul Committed", "Block")


def _opponent_map(events: pd.DataFrame) -> dict:
    """For each (match_id, team_id) return the other team in that match."""
    mapping = {}
    for match_id, grp in events.groupby("match_id"):
        teams = [t for t in grp["team_id"].dropna().unique()]
        if len(teams) == 2:
            a, b = int(teams[0]), int(teams[1])
            mapping[(match_id, a)] = b
            mapping[(match_id, b)] = a
    return mapping


def build(run_id: str | None = None) -> dict:
    run_id = run_id or new_run_id()
    log = get_logger("curate.pressing", run_id)
    warehouse.bootstrap()

    with stage_metrics(run_id, "curate_pressing") as metric:
        events = db.read_sql(
            """
            SELECT e.match_id, e.team_id, t.team_name, e.type,
                   e.location_x, e.minute
            FROM structured.events e
            LEFT JOIN structured.teams t ON t.team_id = e.team_id
            WHERE e.team_id IS NOT NULL
            """
        )
        passes = db.read_sql(
            "SELECT match_id, team_id, x FROM structured.passes WHERE team_id IS NOT NULL"
        )
        metric.rows_in = len(events)

        opp = _opponent_map(events)

        # ---- pressure-event metrics ----
        pressures = events[events["type"] == "Pressure"].copy()
        pr = pressures.groupby(["match_id", "team_id", "team_name"], dropna=True).agg(
            pressures=("type", "count"),
            pressures_opp_half=("location_x", lambda s: int((s > HALFWAY).sum())),
        ).reset_index()
        pr["pressure_share_opp_half"] = np.where(
            pr["pressures"] > 0, pr["pressures_opp_half"] / pr["pressures"], np.nan)

        # match length (minutes) for per-90 normalisation
        match_minutes = events.groupby("match_id")["minute"].max().add(1).rename("mins")
        pr = pr.merge(match_minutes, on="match_id", how="left")
        pr["pressures_per_90"] = pr["pressures"] * 90.0 / pr["mins"].replace(0, np.nan)

        # ---- PPDA ----
        def_actions = events[
            events["type"].isin(DEF_ACTION_TYPES) & (events["location_x"] > PRESS_LINE)
        ].groupby(["match_id", "team_id"]).size().rename("def_actions").reset_index()

        opp_zone_passes = passes[passes["x"] < OPP_PASS_LINE] \
            .groupby(["match_id", "team_id"]).size().rename("passes_in_zone").reset_index()
        zone_lookup = {(r.match_id, int(r.team_id)): int(r.passes_in_zone)
                       for r in opp_zone_passes.itertuples()}

        def ppda_for(row) -> float:
            opp_team = opp.get((row["match_id"], int(row["team_id"])))
            if opp_team is None:
                return np.nan
            allowed = zone_lookup.get((row["match_id"], opp_team), 0)
            da = def_lookup.get((row["match_id"], int(row["team_id"])), 0)
            return allowed / da if da > 0 else np.nan

        def_lookup = {(r.match_id, int(r.team_id)): int(r.def_actions)
                      for r in def_actions.itertuples()}
        pr["ppda"] = pr.apply(ppda_for, axis=1)

        out = pr[["match_id", "team_id", "team_name", "pressures", "pressures_opp_half",
                  "pressure_share_opp_half", "pressures_per_90", "ppda"]]

        db.execute("TRUNCATE curated.pressing")
        db.write_df(out, "pressing", schema="curated", if_exists="append")

        metric.rows_out = len(out)
        metric.detail = {"team_match_rows": len(out),
                         "matches": int(out["match_id"].nunique())}
        log_event(log, "pressing built", rows=len(out),
                  matches=int(out["match_id"].nunique()),
                  median_ppda=round(float(out["ppda"].median(skipna=True)), 2)
                  if out["ppda"].notna().any() else None)
    return {"rows": len(out)}


def main() -> None:
    ap = argparse.ArgumentParser(description="Build per-team-per-match pressing metrics.")
    ap.add_argument("--run-id", default=None)
    ap.parse_args()
    build()


if __name__ == "__main__":
    main()
