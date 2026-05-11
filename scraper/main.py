"""
main.py — Pipeline entry point.

Flow:
  1. Discover the latest completed Race session via session_discovery.
  2. Extract all data via F1DataExtractor.
  3. Load directly to BigQuery via BigQueryLoader.

Configuration via environment variables:
  GCP_PROJECT_ID   (required)        — e.g. "f1-virtual-box"
  BQ_DATASET       (default f1_raw)  — destination dataset
  BQ_LOCATION      (default europe-west1)
  LOOKBACK_DAYS    (default 14)      — how far back to look for races
  ENABLE_RADIO     (default false)   — needs Playwright if true

Exit codes:
  0  — success
  1  — extraction or load failure
  2  — no recent race found (informational, not an error)
"""

import logging
import os
import sys

from session_discovery import discover_latest_session
from bigquery_loader import BigQueryLoader
from f1_scraper import F1DataExtractor


def _env_bool(name: str, default: bool) -> bool:
    val = os.environ.get(name, "").strip().lower()
    if val in ("1", "true", "yes", "y"):
        return True
    if val in ("0", "false", "no", "n"):
        return False
    return default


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
    lookback_days = int(os.environ.get("LOOKBACK_DAYS", "14"))
    enable_radio  = _env_bool("ENABLE_RADIO", False)

    log.info("Pipeline config: project=%s dataset=%s lookback=%dd radio=%s",
             project_id, dataset, lookback_days, enable_radio)

    # ── Step 1: Discover ─────────────────────────────────────────────────────
    info = discover_latest_session(
        lookback_days=lookback_days,
        session_type="Race",
    )
    if info is None:
        log.info("No recent Race session found within lookback window. Nothing to do.")
        return 2

    log.info("Discovered session: %s (round %d, %s)",
             info.session_id, info.round_number,
             info.event_date.strftime("%Y-%m-%d"))

    # ── Step 2 + 3: Extract and load ─────────────────────────────────────────
    bq_loader = BigQueryLoader(
        project_id=project_id,
        dataset=dataset,
        location=location,
    )
    extractor = F1DataExtractor(bq_loader=bq_loader)

    # Refresh the season schedule first. It's cheap (~24 rows for a
    # full season), idempotent (synthetic session_id covers the whole
    # year), and gives downstream marts a canonical calendar dimension.
    log.info("Refreshing season schedule for %d...", info.year)
    schedule_df = extractor.extract_season_schedule(info.year)
    if schedule_df is None:
        log.warning("Season schedule extraction failed; continuing with race data anyway.")

    session_id = extractor.extract_session_data(
        year=info.year,
        event=info.round_number,
        session_name=info.session_type,   # "Race" — mapped internally to "R"
        enable_radio=enable_radio,
    )

    if session_id is None:
        log.error("Extraction failed for %s.", info.session_id)
        return 1

    log.info("✓ Pipeline complete: %s", session_id)
    return 0


if __name__ == "__main__":
    sys.exit(main())
