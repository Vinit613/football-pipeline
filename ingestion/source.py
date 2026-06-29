"""StatsBomb open-data source client (treated as a third-party HTTP source).

Pulls JSON over HTTPS from the public statsbomb/open-data repo. Nothing here
writes to storage -- that is the fetcher's job -- so this stays trivially
unit-testable by mocking ``requests``.
"""
from __future__ import annotations

import requests

from config import settings

_TIMEOUT = 60


def _get(url: str):
    resp = requests.get(url, timeout=_TIMEOUT)
    resp.raise_for_status()
    return resp.json()


def fetch_competitions() -> list[dict]:
    return _get(f"{settings.SOURCE.base_url}/competitions.json")


def fetch_matches(competition_id: int, season_id: int) -> list[dict]:
    return _get(f"{settings.SOURCE.base_url}/matches/{competition_id}/{season_id}.json")


def fetch_events(match_id: int) -> list[dict]:
    return _get(f"{settings.SOURCE.base_url}/events/{match_id}.json")


def fetch_lineups(match_id: int) -> list[dict]:
    return _get(f"{settings.SOURCE.base_url}/lineups/{match_id}.json")
