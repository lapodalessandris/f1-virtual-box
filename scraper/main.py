"""
main.py — Pipeline entry point.

Two ingestion modes (selected by INGEST_MODE):

  latest  (default)
      1. Discover the single most recently completed Race session.
      2. Extract + load it to BigQuery.

  season
      1. Discover EVERY completed Race session in the target season.
      2. Extract + load each one to BigQuery (idempotent, so already-loaded
         rounds are simply overwritten — safe to re-run).

Both modes refresh the season schedule dimension first.

Configuration via environment variables:
  GCP_PROJECT_ID   (required)        — e.g. "f1-virtual-box"
  BQ_DATASET       (default f1_raw)  — destination dataset
  BQ_LOCATION      (default europe-west1)
  INGEST_MODE      (default latest)  — "latest" or "season"
  SEASON_YEAR      (default current) — year to ingest in "season" mode
  LOOKBACK_DAYS    (default 14)      — lookback window for "latest" mode
  SESSION_TYPE     (default Race)    — "Race" or "Sprint"
  ENABLE_RADIO     (default false)   — needs Playwright if true

Exit codes:
  0  — success
  1  — extraction or load failure (in season mode: at least one session failed)
  2  — nothing to do (no recent/seasonal race found — informational)
"""

import logging
import os
import sys
from datetime import datetime, timezone

from session_discovery import (
    discover_latest_session,
    discover_season_sessions,
    SessionInfo,
)
from bigquery_loader import BigQueryLoader
from f1_scraper import F1DataExtractor


def _env_bool(name: str, default: bool) -> bool:
    val = os.environ.get(name, "").strip().lower()
    if val in ("1", "true", "yes", "y"):
        return True
    if val in ("0", "false", "no", "n"):
        return False
    return default


def _process_session(
    extractor: F1DataExtractor,
    info: SessionInfo,
    enable_radio: bool,
    log: logging.Logger,
) -> bool:
    """Extract + load a single discovered session. Returns True on success."""
    log.info("Processing session: %s (round %d, %s)",
             info.session_id, info.round_number,
             info.event_date.strftime("%Y-%m-%d"))

    session_id = extractor.extract_session_data(
        year=info.year,
        event=info.round_number,
        session_name=info.session_type,   # mapped internally to short code
        enable_radio=enable_radio,
    )
    if session_id is None:
        log.error("Extraction failed for %s.", info.session_id)
        return False

    log.info("✓ Loaded: %s", session_id)
    return True


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    log = logging.getLogger("pipeline")

    # ── Config ────────────────────────────────────────────────────────────────
    project_id = os.environ.get("GCP_PROJECT_ID")
    if not project_id:
        log.error("GCP_PROJECT_ID env var is required.")
        return 1

    dataset       = os.environ.get("BQ_DATASET", "f1_raw")
    location      = os.environ.get("BQ_LOCATION", "europe-west1")
    ingest_mode   = os.environ.get("INGEST_MODE", "latest").strip().lower()
    session_type  = os.environ.get("SESSION_TYPE", "Race").strip()
    lookback_days = int(os.environ.get("LOOKBACK_DAYS", "14"))
    enable_radio  = _env_bool("ENABLE_RADIO", False)

    current_year  = datetime.now(timezone.utc).year
    season_year   = int(os.environ.get("SEASON_YEAR", str(current_year)))

    if ingest_mode not in ("latest", "season"):
        log.error("INGEST_MODE must be 'latest' or 'season', got %r.", ingest_mode)
        return 1

    log.info(
        "Pipeline config: project=%s dataset=%s mode=%s type=%s "
        "lookback=%dd season_year=%d radio=%s",
        project_id, dataset, ingest_mode, session_type,
        lookback_days, season_year, enable_radio,
    )

    # ── Discover ──────────────────────────────────────────────────────────────
    if ingest_mode == "season":
        sessions = discover_season_sessions(
            year=season_year,
            session_type=session_type,
        )
        if not sessions:
            log.info("No completed %s sessions found for %d. Nothing to do.",
                     session_type, season_year)
            return 2
        log.info("Discovered %d completed %s session(s) for %d.",
                 len(sessions), session_type, season_year)
        ingest_year = season_year
    else:  # latest
        info = discover_latest_session(
            lookback_days=lookback_days,
            session_type=session_type,
        )
        if info is None:
            log.info("No recent %s session found within lookback window. "
                     "Nothing to do.", session_type)
            return 2
        log.info("Discovered session: %s (round %d, %s)",
                 info.session_id, info.round_number,
                 info.event_date.strftime("%Y-%m-%d"))
        sessions = [info]
        ingest_year = info.year

    # ── Setup extractor + schedule dimension ──────────────────────────────────
    bq_loader = BigQueryLoader(
        project_id=project_id,
        dataset=dataset,
        location=location,
    )
    extractor = F1DataExtractor(bq_loader=bq_loader)

    # Refresh the season schedule first. It's cheap (~24 rows for a
    # full season), idempotent (synthetic session_id covers the whole
    # year), and gives downstream marts a canonical calendar dimension.
    log.info("Refreshing season schedule for %d...", ingest_year)
    schedule_df = extractor.extract_season_schedule(ingest_year)
    if schedule_df is None:
        log.warning("Season schedule extraction failed; "
                    "continuing with race data anyway.")

    # ── Extract + load each discovered session ─────────────────────────────────
    succeeded = 0
    failed = 0
    for info in sessions:
        if _process_session(extractor, info, enable_radio, log):
            succeeded += 1
        else:
            failed += 1

    total = succeeded + failed
    log.info("Ingestion summary (%s mode): %d/%d session(s) succeeded.",
             ingest_mode, succeeded, total)

    if failed:
        log.error("%d session(s) failed.", failed)
        return 1

    log.info("✓ Pipeline complete.")
    return 0


if __name__ == "__main__":
    sys.exit(main())