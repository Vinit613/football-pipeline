"""Pass networks per match: player-to-player pass counts + average positions.

* edges: for each match/team, count completed passes passer -> recipient.
* nodes: for each match/team/player, the average origin position of their
  passes and how many passes they made (used to size/position network nodes).

Only completed passes with a known recipient form edges (an incomplete pass has
no receiving team-mate). Node positions use pass-origin coordinates, the
conventional choice for a pass-network plot.
"""
from __future__ import annotations

import argparse

import pandas as pd

from common import db, warehouse
from common.logging_utils import get_logger, log_event, new_run_id
from common.warehouse import stage_metrics


def build(run_id: str | None = None) -> dict:
    run_id = run_id or new_run_id()
    log = get_logger("curate.pass_network", run_id)
    warehouse.bootstrap()

    with stage_metrics(run_id, "curate_pass_network") as metric:
        passes = db.read_sql(
            """
            SELECT p.match_id, p.team_id, t.team_name,
                   p.player_id AS passer_id, pp.player_name AS passer_name,
                   p.recipient_id, pr.player_name AS recipient_name,
                   p.x, p.y, p.is_completed
            FROM structured.passes p
            LEFT JOIN structured.teams t   ON t.team_id   = p.team_id
            LEFT JOIN structured.players pp ON pp.player_id = p.player_id
            LEFT JOIN structured.players pr ON pr.player_id = p.recipient_id
            """
        )
        metric.rows_in = len(passes)

        completed = passes[passes["is_completed"] & passes["recipient_id"].notna()].copy()

        edges = (
            completed.groupby(
                ["match_id", "team_id", "team_name", "passer_id", "passer_name",
                 "recipient_id", "recipient_name"], dropna=True)
            .size().reset_index(name="pass_count")
        )
        edges["recipient_id"] = edges["recipient_id"].astype(int)

        nodes = (
            passes[passes["passer_id"].notna()]
            .groupby(["match_id", "team_id", "team_name", "passer_id", "passer_name"],
                     dropna=True)
            .agg(avg_x=("x", "mean"), avg_y=("y", "mean"), touches=("x", "count"))
            .reset_index()
            .rename(columns={"passer_id": "player_id", "passer_name": "player_name"})
        )

        db.execute("TRUNCATE curated.pass_network_edges")
        db.execute("TRUNCATE curated.pass_network_nodes")
        db.write_df(edges, "pass_network_edges", schema="curated", if_exists="append")
        db.write_df(nodes, "pass_network_nodes", schema="curated", if_exists="append")

        metric.rows_out = len(edges)
        metric.detail = {"edges": len(edges), "nodes": len(nodes),
                         "matches": int(passes["match_id"].nunique())}
        log_event(log, "pass network built", edges=len(edges), nodes=len(nodes),
                  matches=int(passes["match_id"].nunique()))
    return {"edges": len(edges), "nodes": len(nodes)}


def main() -> None:
    ap = argparse.ArgumentParser(description="Build per-match pass networks.")
    ap.add_argument("--run-id", default=None)
    ap.parse_args()
    build()


if __name__ == "__main__":
    main()
