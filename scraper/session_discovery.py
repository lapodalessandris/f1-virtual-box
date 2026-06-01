"""
session_discovery.py
────────────────────
Finds the most recently completed F1 race or sprint session.

Single source of truth: FastF1
──────────────────────────────
Everything comes from fastf1.get_event_schedule(year):
  • Which events exist and when they happened
  • The canonical EventName (same string the extractor stamps into CSVs)
  • RoundNumber, EventFormat (conventional vs sprint weekend)

No OpenF1 dependency. No httpx. No async. No fuzzy matching.

The schedule gives us event-level dates (the Sunday of each weekend).
We compare against today and walk backwards to find the most recent
event whose race date has passed. "Has passed" means the EventDate
(race day) is before now — we don't need lap-data checks because
FastF1's own get_session() will fail at extraction time if the data
isn't available yet, and that failure is handled cleanly by the
orchestrator.

Sprint detection
────────────────
FastF1's EventFormat field tells us whether a weekend includes a
sprint. On sprint weekends we discover both the Race and the Sprint
as separate SessionInfo objects (Race takes priority). The orchestrator
decides which to process based on the idempotency check.
"""

import logging
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta

import fastf1
import pandas as pd

log = logging.getLogger(__name__)

# Mirrors SESSION_TYPE_MAP in f1_scraper.py — both must agree.
_SESSION_TYPE_TO_CODE: dict[str, str] = {
    "Race":              "R",
    "Sprint":            "S",
    "Qualifying":        "Q",
    "Sprint Qualifying": "SQ",
    "Sprint Shootout":   "SQ",
    "Practice 1":        "FP1",
    "Practice 2":        "FP2",
    "Practice 3":        "FP3",
}


# ── Data model ─────────────────────────────────────────────────────────────────

@dataclass
class SessionInfo:
    """
    The result of discovery. session_id is the canonical key shared by
    every BigQuery table — callers MUST NOT re-derive it.
    """
    session_id:    str           # e.g. "2026_Miami_Grand_Prix_R"
    year:          int
    round_number:  int           # FastF1 round number
    event_name:    str           # FastF1 EventName, e.g. "Miami Grand Prix"
    session_type:  str           # Long form: "Race", "Sprint", …
    session_code:  str           # FastF1 short code: "R", "S", …
    event_date:    datetime      # Race-day date (tz-aware UTC)


# ── Discovery logic ───────────────────────────────────────────────────────────

def _get_completed_events(year: int, now: datetime) -> pd.DataFrame:
    """
    Return the FastF1 schedule for `year`, filtered to events whose
    race day (EventDate) is in the past relative to `now`.

    Excludes testing events (RoundNumber == 0).
    """
    schedule = fastf1.get_event_schedule(year)
    if schedule is None or schedule.empty:
        return pd.DataFrame()

    # Exclude testing rounds
    schedule = schedule[schedule['RoundNumber'] > 0].copy()
    if schedule.empty:
        return pd.DataFrame()

    # Normalise EventDate to tz-aware UTC for comparison.
    # FastF1 returns EventDate as tz-naive (local race-day date).
    event_dates = pd.to_datetime(schedule['EventDate'])
    if event_dates.dt.tz is None:
        event_dates = event_dates.dt.tz_localize('UTC')
    else:
        event_dates = event_dates.dt.tz_convert('UTC')
    schedule['_event_date_utc'] = event_dates

    # Keep only events whose race day has passed
    completed = schedule[schedule['_event_date_utc'] < now].copy()
    return completed


def _build_session_info(
    year: int,
    event_row: pd.Series,
    session_type: str,
) -> SessionInfo:
    """Construct a SessionInfo from a schedule row + session type."""
    event_name   = event_row['EventName']
    round_number = int(event_row['RoundNumber'])
    event_date   = event_row['_event_date_utc'].to_pydatetime()

    session_code = _SESSION_TYPE_TO_CODE.get(session_type, session_type)
    session_id   = f"{year}_{event_name.replace(' ', '_')}_{session_code}"

    return SessionInfo(
        session_id   = session_id,
        year         = year,
        round_number = round_number,
        event_name   = event_name,
        session_type = session_type,
        session_code = session_code,
        event_date   = event_date,
    )


def discover_season_sessions(
    year: "int | None" = None,
    session_type: str = "Race",
) -> "list[SessionInfo]":
    """
    Find every completed F1 session of `session_type` in a season.

    Unlike discover_latest_session, this ignores the lookback window and
    returns ALL completed events for the year, oldest-first. Used for a
    full-season ingestion / backfill.

    Args:
        year         : season to scan (defaults to the current year).
        session_type : "Race" or "Sprint". For "Sprint", conventional
                       weekends (no sprint) are skipped automatically.

    Returns:
        A list of SessionInfo, ordered oldest → newest. Empty if no
        completed events exist for the year.
    """
    now  = datetime.now(timezone.utc)
    year = year or now.year

    log.info(
        "Scanning FastF1 schedule for ALL %s sessions in %d …",
        session_type, year,
    )

    completed = _get_completed_events(year, now)
    if completed.empty:
        log.info("No completed events found in the %d schedule.", year)
        return []

    completed_sorted = completed.sort_values('_event_date_utc', ascending=True)

    out: "list[SessionInfo]" = []
    for _, event_row in completed_sorted.iterrows():
        event_format = event_row.get('EventFormat', 'conventional')

        # Sprint requested but this is a conventional weekend → skip.
        if session_type == "Sprint" and event_format == 'conventional':
            continue

        out.append(_build_session_info(year, event_row, session_type))

    log.info("Discovered %d completed %s session(s) for %d.",
             len(out), session_type, year)
    return out


def discover_latest_session(
    lookback_days: int = 14,
    session_type: str = "Race",
) -> "SessionInfo | None":
    """
    Find the most recently completed F1 session using FastF1 only.

    Args:
        lookback_days : how far back to look (default 14 days).
        session_type  : "Race" or "Sprint". The orchestrator calls this
                        once for "Race"; if you want sprint support,
                        call again with "Sprint" and check idempotency.

    Returns:
        SessionInfo on success, None if no completed event exists
        within the lookback window.
    """
    now    = datetime.now(timezone.utc)
    cutoff = now - timedelta(days=lookback_days)
    year   = now.year

    log.info(
        "Scanning FastF1 schedule for %d (lookback=%d days, type=%s) …",
        year, lookback_days, session_type,
    )

    completed = _get_completed_events(year, now)
    if completed.empty:
        log.info("No completed events found in the %d schedule.", year)
        return None

    # Filter to events within the lookback window
    recent = completed[completed['_event_date_utc'] >= cutoff]
    if recent.empty:
        log.info(
            "No events within the last %d days. "
            "Most recent was round %d (%s) on %s.",
            lookback_days,
            int(completed.iloc[-1]['RoundNumber']),
            completed.iloc[-1]['EventName'],
            completed.iloc[-1]['_event_date_utc'].strftime('%Y-%m-%d'),
        )
        return None

    # Walk newest-first
    recent_sorted = recent.sort_values('_event_date_utc', ascending=False)

    for _, event_row in recent_sorted.iterrows():
        event_name   = event_row['EventName']
        round_number = int(event_row['RoundNumber'])
        event_format = event_row.get('EventFormat', 'conventional')
        event_date   = event_row['_event_date_utc'].to_pydatetime()

        # Sprint-weekend check: if caller wants "Sprint" but this is a
        # conventional weekend, skip it.
        if session_type == "Sprint" and event_format == 'conventional':
            continue

        info = _build_session_info(year, event_row, session_type)

        log.info(
            "Discovered: %s (round %d, format=%s, date=%s)",
            info.session_id, round_number, event_format,
            event_date.strftime('%Y-%m-%d'),
        )
        return info

    log.info(
        "No %s sessions found within the last %d days.",
        session_type, lookback_days,
    )
    return None


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    info = discover_latest_session(lookback_days=90)
    print(info)