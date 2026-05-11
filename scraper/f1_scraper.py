"""
FastF1 Comprehensive Data Extractor for Tableau
================================================
Unified pipeline extracting per session:
  - Session info, lap timing, race results, weather
  - Driver telemetry (X/Y from raw position data, rotated)
  - Static circuit layout (raw position data, rotated; same frame as telemetry)
  - Animated circuit (time-expanded, flag-coloured, for Tableau Pages)
  - Track status, session status, race control messages
  - Team radio transcripts (scraped + cleaned)

Coordinate alignment guarantee
──────────────────────────────
Both the circuit layout and the per-driver telemetry pull X/Y from the
SAME source — `lap.get_pos_data()` — and apply the SAME rotation
(`circuit_info.rotation`). Speed, gear, throttle, etc. come from
`lap.get_car_data()` and are merged onto the position stream by timestamp.

This is the only way to guarantee the two Tableau sheets share an
identical coordinate frame on every track. Mixing get_telemetry() with
get_pos_data() produces tracks where the layers drift on some circuits
(China, Miami) and not others (Japan, Australia).

Radio scraping
──────────────
Requires Playwright. Resolved automatically from the transcripts site's
own /archive index — no external transcript_id lookup needed.

Carry-overs from f1_v2
──────────────────────
Four things were ported from f1_v2.py to keep the orchestrator and
BigQuery side working without changes:

  [P1] SESSION_TYPE_MAP — extract_session_data accepts both FastF1 short
       codes ('R', 'S', 'Q', …) AND OpenF1 long names ('Race', 'Sprint',
       'Qualifying', …) and maps the latter automatically. The
       orchestrator passes whatever session_discovery emits, which is
       OpenF1 form, and this layer deals with the translation.

  [P2] FASTF1_CACHE env var — the cache directory honours
       os.environ['FASTF1_CACHE'] so Cloud Run jobs can mount a persistent
       cache volume without code changes. Defaults to './fastf1_cache'.

  [P3] extract_session_data returns session_id (str) on success, None on
       failure — not bool. The session_id is built from FastF1's authoritative
       EventName (e.g. "Japanese_Grand_Prix") + the FastF1 short code, and
       must be the exact string that lands in every CSV row + the BigQuery
       _pipeline_metadata table. Returning it lets the caller use it
       verbatim instead of re-deriving (and possibly mis-deriving) it.

  [P4] logging.getLogger(__name__) — print() statements remain for the
       step-by-step extraction trace (useful in Cloud Run logs as-is) but
       a module-level logger exists for callers that need it.
"""

import asyncio
import logging
import os
import re
import warnings
from datetime import datetime
from pathlib import Path

import fastf1
import numpy as np
import pandas as pd
import polars as pl

warnings.filterwarnings('ignore')
log = logging.getLogger(__name__)  # [P4]

# ── Optional Playwright import ─────────────────────────────────────────────────
try:
    from playwright.async_api import async_playwright
    PLAYWRIGHT_AVAILABLE = True
except ImportError:
    PLAYWRIGHT_AVAILABLE = False

# ── Cache ──────────────────────────────────────────────────────────────────────
# [P2] Honour FASTF1_CACHE env var for Cloud Run / containerised runs.
cache_dir = Path(os.environ.get('FASTF1_CACHE', 'fastf1_cache'))
cache_dir.mkdir(parents=True, exist_ok=True)
fastf1.Cache.enable_cache(str(cache_dir))


# ── Status map (shared constant) ───────────────────────────────────────────────
STATUS_MAP = {
    '1': 'Track Clear',
    '2': 'Yellow',
    '3': 'SC',
    '4': 'SC Deployed',
    '5': 'Red',
    '6': 'VSC',
    '7': 'VSC Ending',
}

# [P1] OpenF1 session_type → FastF1 session identifier.
# Mirrors _SESSION_TYPE_TO_CODE in session_discovery.py; both must agree.
SESSION_TYPE_MAP = {
    'Race':              'R',
    'Sprint':            'S',
    'Qualifying':        'Q',
    'Sprint Qualifying': 'SQ',
    'Sprint Shootout':   'SQ',
    'Practice 1':        'FP1',
    'Practice 2':        'FP2',
    'Practice 3':        'FP3',
}

# ── Radio cleaning constants ───────────────────────────────────────────────────
RADIO_BAD_PHRASES = [
    "b-bal offset plus one hundred",
    "turn 80",
    "turn 90",
    "toronto 2015 pan am",
    "thank you for watching",
]
RADIO_LOOP_PATTERN = re.compile(r'\b(\w+)(?:\W+\1\b){4,}', re.IGNORECASE)
RADIO_BASE_URL = "https://transcripts.recursiveprojects.cloud"
_RADIO_SESSION_HREF = re.compile(r'^/archive/(\d+)$')


# ── Single-source coordinate helpers ───────────────────────────────────────────
# Module-level so the contract is impossible to bypass: every X/Y in every
# output goes through rotate_xy with the same angle. No per-method fallbacks.

def rotate_xy(x, y, angle_deg):
    """
    Rotate raw FastF1 X/Y by the circuit_info rotation angle.
    Standard FastF1 matrix: [[cos, sin], [-sin, cos]].
    """
    angle_rad = angle_deg / 180 * np.pi
    cos_a, sin_a = np.cos(angle_rad), np.sin(angle_rad)
    x = np.asarray(x, dtype='float64')
    y = np.asarray(y, dtype='float64')
    return x * cos_a + y * sin_a, -x * sin_a + y * cos_a


def get_track_angle(session):
    """Resolve circuit rotation in degrees, or 0.0 if unavailable."""
    try:
        return float(session.get_circuit_info().rotation)
    except Exception:
        return 0.0


class F1DataExtractor:
    """Extracts comprehensive F1 session data and saves to CSV files."""

    def __init__(self, output_dir='f1_data', bq_loader=None):
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.bq_loader = bq_loader  # if set, _write_csv routes to BigQuery instead
        if bq_loader is None:
            print(f"Output directory: {self.output_dir.absolute()}")
        else:
            print(f"Output: BigQuery (project={bq_loader.project_id}, dataset={bq_loader.dataset})")

    # ── Public entry points ────────────────────────────────────────────────────

    def extract_session_data(self, year, event, session_name, enable_radio=True):
        """
        Full extraction pipeline for one session.

        Args:
            year         : int — e.g. 2026
            event        : str | int — event name or round number
            session_name : str — FastF1 short code ('R', 'S', 'Q', 'FP1', …)
                                 OR OpenF1 long form ('Race', 'Sprint', …).
                                 Long form is mapped automatically. [P1]
            enable_radio : bool — scrape team radio transcripts (Playwright).

        Returns:
            str  — the session_id stamped into every produced CSV
                   (e.g. "2026_Japanese_Grand_Prix_R"). Callers should pass
                   this string verbatim to load_session_to_bigquery() so
                   that data tables and _pipeline_metadata share one key. [P3]
            None — if extraction failed.
        """
        # [P1] Normalise OpenF1-style names to FastF1 short codes.
        session_name = SESSION_TYPE_MAP.get(session_name, session_name)

        print(f"\n{'='*60}")
        print(f"Processing: {year} {event} – {session_name}")
        print(f"{'='*60}")

        try:
            session = fastf1.get_session(year, event, session_name)
            session.load(telemetry=True, laps=True, weather=True, messages=True)

            # [P3] One canonical session_id for this run, derived from
            # FastF1's authoritative EventName + short code.
            event_name = session.event['EventName'].replace(' ', '_')
            session_id = f"{year}_{event_name}_{session_name}"

            # Resolve track rotation ONCE per session. Every X/Y output uses it.
            track_angle = get_track_angle(session)
            print(f"  → Track rotation: {track_angle:.1f}°")

            self._extract_session_info(session, session_id)
            self._extract_laps_data(session, session_id)
            self._extract_results_data(session, session_id)
            self._extract_weather_data(session, session_id)

            # Layout FIRST so we know the track's legitimate X/Y bounds,
            # then telemetry uses those bounds to flag GPS-glitch outliers
            # as OffTrack. Both use get_pos_data + the same rotation.
            circuit_pl = self._extract_circuit_layout(session, session_id, track_angle)
            self._extract_telemetry_data(session, session_id, track_angle,
                                         circuit_pl=circuit_pl)
            if circuit_pl is not None:
                self._generate_animated_circuit(session, circuit_pl, session_id)

            self._extract_track_status(session, session_id)
            self._extract_session_status(session, session_id)
            self._extract_race_control_messages(session, session_id)
            self._extract_radio_data(session, session_id, enable_radio)

            print(f"\n✓ Successfully extracted all data for {session_id}")
            # [P3] Return the canonical id so the orchestrator passes it
            # straight to BigQuery without re-deriving.
            return session_id

        except Exception as e:
            print(f"\n✗ Error processing {year} {event} {session_name}: {str(e)}")
            import traceback; traceback.print_exc()
            return None

    def extract_season_schedule(self, year):
        """
        Extract and save the season calendar.

        The schedule has no session_id natively (it lists all sessions
        of all events). We inject a session-level synthetic id so the
        BigQueryLoader can apply its idempotent DELETE+APPEND pattern:
        re-running the scraper rewrites the whole season's schedule
        atomically.
        """
        try:
            schedule = fastf1.get_event_schedule(year)
            schedule['year'] = year

            # Datetime64 columns get serialized as strings — same as
            # the original behaviour, but explicit. tz-aware columns
            # (Session*Date) keep their offset in the string form.
            for col in schedule.select_dtypes(include=['datetime64']).columns:
                schedule[col] = schedule[col].astype(str)

            # Synthetic session_id for the whole season's schedule.
            # All rows share it: the loader treats the schedule as one
            # logical "session" for idempotency purposes.
            session_id = f"{year}_season_schedule"
            schedule['session_id'] = session_id

            df_pl = self._pandas_to_polars(schedule)
            self._write_csv(df_pl, self.output_dir / f"{session_id}.csv")
            print(f"✓ Season schedule saved ({len(schedule)} events)")
            return schedule
        except Exception as e:
            print(f"✗ Error extracting season schedule: {str(e)}")
            return None

    def extract_full_season(self, year, sessions=None, completed_only=True,
                            enable_radio=True):
        """Extract data for every event in a season."""
        if sessions is None:
            sessions = ['FP1', 'FP2', 'FP3', 'Q', 'SQ', 'S', 'R']

        print(f"\n{'#'*60}")
        print(f"# Extracting Full Season: {year}")
        print(f"# Sessions: {', '.join(sessions)}")
        print(f"# Radio scraping: {'enabled' if enable_radio else 'disabled'}")
        print(f"{'#'*60}")

        schedule = self.extract_season_schedule(year)
        if schedule is None:
            return

        if completed_only:
            schedule['EventDate'] = pd.to_datetime(schedule['EventDate'])
            schedule = schedule[schedule['EventDate'] < datetime.now()]
            print(f"Found {len(schedule)} completed rounds for {year}")

        schedule = schedule[~schedule['EventName'].str.lower().str.contains('test')]

        success_count = 0
        total_count = 0
        for _, event in schedule.iterrows():
            for session_name in sessions:
                total_count += 1
                print(f"\n→ Attempting: {event['EventName']} – {session_name}")
                try:
                    if self.extract_session_data(
                        year, event['RoundNumber'], session_name,
                        enable_radio=enable_radio,
                    ):
                        success_count += 1
                except Exception as e:
                    print(f"  ✗ Error: {str(e)}")

        print(f"\n{'#'*60}")
        print(f"# Extraction complete: {success_count}/{total_count} sessions")
        print(f"# Output: {self.output_dir.absolute()}")
        print(f"{'#'*60}\n")

    # ── DataFrame helpers ──────────────────────────────────────────────────────

    def _convert_timedeltas_to_seconds(self, df, exclude_cols=None):
        exclude_cols = exclude_cols or []
        df = df.copy()
        for col in df.columns:
            if col not in exclude_cols and pd.api.types.is_timedelta64_dtype(df[col]):
                df[f'{col}_seconds'] = df[col].dt.total_seconds()
                df = df.drop(columns=[col])
        return df

    def _pandas_to_polars(self, df):
        try:
            df = self._convert_timedeltas_to_seconds(df)
            return pl.from_pandas(df)
        except Exception as e:
            print(f"  ⚠ Polars conversion issue, keeping pandas: {str(e)}")
            return df

    def _write_csv(self, df, filepath):
        """
        If a BigQuery loader is configured, route to BQ instead of CSV.
        The filepath stem becomes the table name (e.g. session_id_laps -> 'laps').
        """
        if self.bq_loader is not None:
            # filepath is like '.../2026_Japanese_Grand_Prix_R_laps.csv'
            # We need: table_name='laps', session_id='2026_Japanese_Grand_Prix_R'
            stem = Path(filepath).stem  # '2026_Japanese_Grand_Prix_R_laps'
            # Find session_id by stripping the trailing table-name suffix.
            # All multi-table outputs follow pattern: {session_id}_{table}.
            # Season schedule is the only one that doesn't carry a session_id.
            if stem.endswith('_season_schedule'):
                # No session_id — use a synthetic one based on the year.
                year = stem.split('_')[0]
                session_id = f"{year}_season_schedule"
                table_name = 'season_schedule'
            else:
                # Try known table suffixes longest-first to disambiguate
                # (e.g. 'session_status' before 'status').
                known_tables = [
                    'circuit_animated', 'circuit_layout', 'race_control',
                    'session_info', 'session_status', 'track_status',
                    'telemetry', 'weather', 'results', 'radio', 'laps',
                ]
                table_name = None
                for t in sorted(known_tables, key=len, reverse=True):
                    if stem.endswith(f'_{t}'):
                        table_name = t
                        session_id = stem[: -(len(t) + 1)]
                        break
                if table_name is None:
                    raise ValueError(f"Cannot derive table name from '{stem}'")

            self.bq_loader.load(df, table_name, session_id)
            return

        # Fallback: original CSV behaviour
        if isinstance(df, pl.DataFrame):
            df.write_csv(filepath)
        else:
            df.to_csv(filepath, index=False)

    # ── Coordinate-bearing extractions ────────────────────────────────────────
    # These are the ONLY two methods that touch X/Y. Both use the same recipe:
    #   1. Get raw position data via lap.get_pos_data()
    #   2. Rotate by track_angle
    # Anything that diverges from this recipe will desync the layers.

    def _extract_telemetry_data(self, session, session_id, track_angle,
                                sample_rate=25, circuit_pl=None):
        """
        Per-driver telemetry. X/Y come from get_pos_data() (raw position
        stream), then are rotated. Speed/gear/throttle/brake/RPM/DRS come
        from get_car_data() and are merged onto the position timestamps.

        This guarantees the X/Y frame is byte-identical with the circuit
        layout, because both files use get_pos_data() + the same rotation.

        On-track flag (NOT a filter)
        ────────────────────────────
        We add a boolean column `OnRacingLine`. All rows are kept —
        dropping rows would break per-driver path continuity and the
        Tableau Pages animation along with it.

        OnRacingLine is True when ALL of:
          • Speed >= 50  (rules out pit crawls, formation-lap creep)
          • X within layout bounds ± 5% padding  (rules out GPS spikes)
          • Y within layout bounds ± 5% padding

        Use the flag in Tableau as a *display* filter on the telemetry
        sheet only: drag `OnRacingLine` to Filters, set to True. Pit-lane
        and glitched samples disappear from the view, the underlying
        timeline stays complete. The circuit layout sheet doesn't need
        this filter.

        Args:
            track_angle : circuit rotation in degrees (resolved once per session).
            sample_rate : take every Nth sample after merging.
            circuit_pl  : the rotated layout DataFrame, used for X/Y bounds
                          clamping. If None, only the Speed filter applies.
        """
        try:
            print(f"  → Extracting telemetry (sample_rate=1/{sample_rate})...")

            # Compute layout bounds with 5% padding on each side. Anything
            # outside this is a GPS glitch — a real F1 car can't be there.
            x_min = y_min = x_max = y_max = None
            if circuit_pl is not None:
                try:
                    track_pts = circuit_pl.filter(pl.col('type') == 'track_layout') \
                                          .select(['X', 'Y']).to_pandas() \
                        if 'type' in circuit_pl.columns \
                        else circuit_pl.select(['X', 'Y']).to_pandas()
                    if len(track_pts) > 0:
                        x_min, x_max = track_pts['X'].min(), track_pts['X'].max()
                        y_min, y_max = track_pts['Y'].min(), track_pts['Y'].max()
                        x_pad = (x_max - x_min) * 0.05
                        y_pad = (y_max - y_min) * 0.05
                        x_min, x_max = x_min - x_pad, x_max + x_pad
                        y_min, y_max = y_min - y_pad, y_max + y_pad
                        print(f"     Bounds clamp: X [{x_min:.0f}, {x_max:.0f}], "
                              f"Y [{y_min:.0f}, {y_max:.0f}]")
                except Exception as e:
                    print(f"     ⚠ Could not derive bounds: {e}")
                    x_min = None  # disables clamp

            all_rows = []

            for driver in session.drivers:
                try:
                    driver_laps = session.laps.pick_drivers(driver)
                    if driver_laps.empty:
                        continue

                    # Position stream: X, Y, Z, Status, SessionTime, Date.
                    # Raw source — no resampling, no merging.
                    pos = driver_laps.get_pos_data()
                    if pos.empty:
                        continue

                    # Car data: Speed, RPM, nGear, Throttle, Brake, DRS,
                    # plus DriverAhead and DistanceToDriverAhead (added
                    # via FastF1's add_driver_ahead).
                    #
                    # add_driver_ahead() must be applied per-lap to avoid
                    # integration error — FastF1 docs warn that running
                    # it across multi-lap windows produces drift in the
                    # DistanceToDriverAhead values. So we iterate this
                    # driver's laps, call .add_driver_ahead() on each
                    # lap's car_data, and concat. Failure on any one
                    # lap is fine — that lap just won't have those two
                    # columns; we keep going.
                    car_pieces = []
                    for _, single_lap in driver_laps.iterrows():
                        try:
                            lap_car = single_lap.get_car_data()
                            if lap_car is None or lap_car.empty:
                                continue
                            try:
                                lap_car = lap_car.add_driver_ahead()
                            except Exception:
                                # add_driver_ahead can fail on chaotic
                                # laps (red flags, partial data); skip
                                # the enrichment for this lap, keep
                                # the base car_data.
                                pass

                            # Per-lap distance integration.
                            # The FastF1 docs explicitly recommend doing
                            # this per-lap to avoid integration error
                            # piling up across the whole session.
                            # Each lap's Distance restarts at 0 — that's
                            # intentional. To get a "session-cumulative"
                            # distance you'd add (lap_number - 1) * lap_length,
                            # but that's better done in dbt where laps and
                            # telemetry can be joined.
                            try:
                                lap_car = lap_car.add_distance()
                                lap_car = lap_car.add_relative_distance()
                            except Exception:
                                pass

                            car_pieces.append(lap_car)
                        except Exception:
                            continue

                    if car_pieces:
                        car = pd.concat(car_pieces, ignore_index=True)
                    else:
                        # Fallback to whole-driver car_data if per-lap
                        # iteration produced nothing — still no
                        # DriverAhead but at least Speed/RPM/etc.
                        try:
                            car = driver_laps.get_car_data()
                        except Exception:
                            car = pd.DataFrame()

                    df = pos.copy()

                    if not car.empty and 'SessionTime' in car.columns \
                            and 'SessionTime' in df.columns:
                        # 'Source' exists on both pos and car; rename car's to
                        # avoid the merge_asof '_x'/'_y' suffix dance.
                        if 'Source' in car.columns:
                            car = car.rename(columns={'Source': 'Source_car'})

                        car_cols = [c for c in
                                    ['SessionTime', 'Speed', 'RPM', 'nGear',
                                     'Throttle', 'Brake', 'DRS',
                                     'DriverAhead', 'DistanceToDriverAhead',
                                     'Source_car',
                                     'Distance', 'RelativeDistance']
                                    if c in car.columns]
                        
                        df = pd.merge_asof(
                            df.sort_values('SessionTime'),
                            car[car_cols].sort_values('SessionTime'),
                            on='SessionTime',
                            direction='backward',
                        )

                    # Downsample. All rows still present, just every Nth.
                    df = df.iloc[::sample_rate].copy()

                    df['session_id'] = session_id
                    df['Driver'] = driver

                    if 'Date' in df.columns:
                        df['Date'] = df['Date'].astype(str)

                    all_rows.append(df)

                except Exception:
                    continue

            if not all_rows:
                print(f"  ⚠ No telemetry data available")
                return

            combined = pd.concat(all_rows, ignore_index=True)

            # Single rotation pass for the whole driver set. This must
            # happen BEFORE the bounds check, because bounds are in the
            # rotated frame.
            combined['X'], combined['Y'] = rotate_xy(
                combined['X'].values, combined['Y'].values, track_angle
            )

            # OnRacingLine flag: speed + bounds + stuck-coordinate check.
            # All checks see the rotated coordinates.
            speed_ok = (combined['Speed'] >= 50) if 'Speed' in combined.columns \
                       else pd.Series(True, index=combined.index)

            if x_min is not None:
                bounds_ok = (
                    (combined['X'] >= x_min) & (combined['X'] <= x_max) &
                    (combined['Y'] >= y_min) & (combined['Y'] <= y_max)
                )
                glitch_count = (~bounds_ok).sum()
                if glitch_count > 0:
                    print(f"     {glitch_count} sample(s) flagged out-of-bounds "
                          f"(GPS glitches)")
            else:
                bounds_ok = pd.Series(True, index=combined.index)

            # Stuck-coordinate detection. FastF1's position feed sometimes
            # fills gaps with a frozen "last known" coordinate — the same
            # (X,Y) is repeated across samples and across drivers. Real
            # racing-line points are visited briefly by each driver (≤4
            # dwell-samples even at slow chicanes), so a single driver
            # landing on the exact same coordinate 5+ times is the
            # signature of a frozen feed.
            xy_key = list(zip(combined['X'].round(0), combined['Y'].round(0)))
            combined['_xy_key'] = xy_key
            max_dwell_per_xy = (combined.groupby('_xy_key')['Driver']
                                        .apply(lambda s: s.value_counts().max()))
            stuck_xys = set(max_dwell_per_xy[max_dwell_per_xy >= 5].index)
            stuck_mask = combined['_xy_key'].isin(stuck_xys)
            stuck_count = stuck_mask.sum()
            combined = combined.drop(columns=['_xy_key'])
            if stuck_count > 0:
                print(f"     {stuck_count} sample(s) flagged as stuck-coordinate "
                      f"({len(stuck_xys)} bad point(s) detected)")
            stuck_ok = ~stuck_mask

            combined['OnRacingLine'] = speed_ok & bounds_ok & stuck_ok

            df_pl = self._pandas_to_polars(combined)
            self._write_csv(df_pl, self.output_dir / f"{session_id}_telemetry.csv")
            print(f"  → Telemetry data saved ({len(combined):,} samples)")

        except Exception as e:
            print(f"  ✗ Error extracting telemetry: {str(e)}")
            import traceback; traceback.print_exc()

    def _extract_circuit_layout(self, session, session_id, track_angle):
        """
        Static circuit layout: track shape + corner markers.

        Track shape comes from a SINGLE LAP - the one with the densest
        position data across the whole field. A single clean lap is the
        actual racing line: every kink is a real kink, every curve a
        real curve. Aggregating multiple drivers and bucket-averaging
        produces a smoothed, lossy outline that rounds off real track
        features (chicane apexes, corner tightening points).

        Why "densest" rather than "fastest":
          The fastest lap's position feed is sometimes sparse (Shanghai
          2026 returned only ~360 points for the fastest driver). We
          scan every lap from every driver and take the one with the
          most position samples. That is the most detailed real lap
          available in the session.

        Stuck-coordinate filter applies per-lap so a candidate lap with
        a frozen-feed glitch (same X,Y repeated 5+ times) is skipped
        before being considered for density ranking.

        Corners come from circuit_info, rotated by the same angle.
        """
        try:
            print(f"  -> Generating circuit layout (densest single lap)...")

            # 1. Reference fastest lap for Distance values.
            # Distance is needed for sector assignment. Pull it from the
            # fastest lap telemetry, then map onto the chosen lap's
            # position grid via a normalized 0..1 axis.
            fastest_lap = session.laps.pick_fastest()
            if fastest_lap['LapTime'] is None:
                try:
                    fastest_lap = session.laps.pick_track_status('1').iloc[0]
                except Exception:
                    fastest_lap = session.laps.iloc[0]

            ref_tel = fastest_lap.get_telemetry()
            ref_distance = (ref_tel['Distance'].values
                            if 'Distance' in ref_tel.columns else None)
            max_dist = float(ref_tel['Distance'].max()) \
                       if ref_distance is not None and len(ref_distance) > 0 \
                       else 0.0

            # 2. Find the densest clean lap.
            #
            # Selection strategy: tiered candidate pools. We try the
            # strictest "clean racing lap" pool first; if that's empty
            # (chaotic sessions, red flags, very few timed laps) we
            # progressively relax. Within whichever pool produces hits,
            # we still pick the densest position-sample-count lap and
            # still reject any lap with stuck-coordinate samples.
            #
            # Why tiered (and not just "all laps + density"): on Suzuka
            # and similar tracks the densest lap was sometimes an in-lap
            # or out-lap, which traces a different path through part of
            # the circuit (pit entry/exit). The lap LOOKED dense but the
            # rendered shape had crossings and parallel runs.
            #
            # Pools, in order of preference:
            #   1. pick_quicklaps() AND no PitInTime AND no PitOutTime
            #      → standard racing laps. The cleanest signal.
            #   2. session.laps with no PitInTime AND no PitOutTime
            #      → exclude pit involvement only.
            #   3. session.laps (all of them)
            #      → last resort, original behaviour.
            def _pool_quicklaps_no_pit(laps):
                try:
                    pool = laps.pick_quicklaps()
                except Exception:
                    return None
                if pool is None or pool.empty:
                    return None
                if 'PitInTime' in pool.columns:
                    pool = pool[pool['PitInTime'].isna()]
                if 'PitOutTime' in pool.columns:
                    pool = pool[pool['PitOutTime'].isna()]
                return pool if not pool.empty else None

            def _pool_no_pit(laps):
                pool = laps
                if 'PitInTime' in pool.columns:
                    pool = pool[pool['PitInTime'].isna()]
                if 'PitOutTime' in pool.columns:
                    pool = pool[pool['PitOutTime'].isna()]
                return pool if not pool.empty else None

            pool_attempts = [
                ("quick + no pit", _pool_quicklaps_no_pit(session.laps)),
                ("no pit",         _pool_no_pit(session.laps)),
                ("all laps",       session.laps),
            ]

            best_pos = None
            best_lap_info = None
            chosen_pool_label = None

            for label, pool in pool_attempts:
                if pool is None or pool.empty:
                    continue

                pool_best_pos = None
                pool_best_info = None

                for _, lap in pool.iterrows():
                    try:
                        lap_pos = lap.get_pos_data()
                        if lap_pos is None or lap_pos.empty:
                            continue
                        if 'X' not in lap_pos.columns:
                            continue

                        # Stuck-coordinate check (frozen-feed glitch):
                        # if any exact (X,Y) appears 5+ times in this
                        # lap the feed froze; skip it.
                        xy_pairs = list(zip(lap_pos['X'].round(0),
                                            lap_pos['Y'].round(0)))
                        counts = pd.Series(xy_pairs).value_counts()
                        if (counts >= 5).any():
                            continue

                        n_samples = len(lap_pos)
                        if pool_best_pos is None or n_samples > len(pool_best_pos):
                            pool_best_pos = lap_pos
                            lap_num = lap.get('LapNumber', 0)
                            pool_best_info = (
                                lap.get('Driver', '?'),
                                int(lap_num) if pd.notna(lap_num) else 0,
                                n_samples,
                            )
                    except Exception:
                        continue

                if pool_best_pos is not None:
                    best_pos = pool_best_pos
                    best_lap_info = pool_best_info
                    chosen_pool_label = label
                    break  # first pool that produced a candidate wins

            if best_pos is None:
                # True last-ditch: use fastest_lap raw, no checks.
                print(f"    ! No clean lap found in any pool, using fastest lap raw")
                best_pos = fastest_lap.get_pos_data()
                lap_num = fastest_lap.get('LapNumber', 0)
                best_lap_info = (
                    fastest_lap.get('Driver', '?'),
                    int(lap_num) if pd.notna(lap_num) else 0,
                    len(best_pos),
                )
                chosen_pool_label = "fastest fallback"

            print(f"     Selected lap: driver {best_lap_info[0]} "
                  f"lap {best_lap_info[1]} ({best_lap_info[2]} points) "
                  f"[pool: {chosen_pool_label}]")

            # 3. Build layout from the selected lap's raw data.
            # No bucketing, no averaging, no smoothing - the actual lap.
            #
            # We sort by SessionTime defensively to guarantee points are
            # in driving order. lap.get_pos_data() typically returns them
            # in time order already, but the sort is cheap and prevents
            # any rendering polyline from zigzagging if a future FastF1
            # version changes that behavior.
            best_pos_sorted = best_pos.copy()
            if 'SessionTime' in best_pos_sorted.columns:
                best_pos_sorted = best_pos_sorted.sort_values('SessionTime') \
                                                 .reset_index(drop=True)
            else:
                best_pos_sorted = best_pos_sorted.reset_index(drop=True)

            layout = best_pos_sorted[['X', 'Y', 'Z']].copy()

            # Distance via interpolation from the fastest-lap telemetry's
            # distance axis. Both arrays cover one lap, so a 0..1 axis
            # gives a reasonable mapping for sector assignment.
            if ref_distance is not None and len(ref_distance) > 1 \
                    and len(layout) > 1:
                layout['Distance'] = np.interp(
                    np.linspace(0.0, 1.0, len(layout)),
                    np.linspace(0.0, 1.0, len(ref_distance)),
                    ref_distance,
                )
            else:
                layout['Distance'] = 0.0

            # 4. Rotate (same angle, same function as telemetry).
            layout['X'], layout['Y'] = rotate_xy(
                layout['X'].values, layout['Y'].values, track_angle
            )

            for col in ['X', 'Y', 'Z', 'Distance']:
                layout[col] = layout[col].astype('float64')

            # Sector assignment
            sector_len = max_dist / 3 if max_dist > 0 else 1
            layout['Sector'] = layout['Distance'].apply(
                lambda d: 1 if d <= sector_len else (2 if d <= 2 * sector_len else 3)
            ).astype('float64')
            layout['session_id'] = session_id
            layout['type'] = 'track_layout'

            layout_pl = pl.from_pandas(layout)

            # Corners - rotate by the same angle
            corners_pl = None
            try:
                circuit_info = session.get_circuit_info()
                corners = circuit_info.corners.copy()
                if {'X', 'Y'}.issubset(corners.columns):
                    corners['X'], corners['Y'] = rotate_xy(
                        corners['X'].values, corners['Y'].values, track_angle
                    )
                corners['session_id'] = session_id
                corners['type'] = 'corner_marker'
                for col in ['X', 'Y', 'Z', 'Distance', 'Angle', 'Sector', 'Number']:
                    if col in corners.columns:
                        corners[col] = corners[col].astype('float64')
                    elif col in ['X', 'Y', 'Z', 'Distance']:
                        corners[col] = 0.0
                corners_pl = pl.from_pandas(corners)
            except Exception as e:
                print(f"    ! Could not extract corner markers: {e}")
            
            # Marshal lights & marshal sectors — same schema as corners.
            # Both use circuit_info, both need to be rotated by the same
            # angle to share the layout's coordinate frame.
            #
            # Marshal lights: positions of the marshal posts' flag lights
            # around the circuit. Useful for visualizing local flag zones.
            #
            # Marshal sectors: subdivisions of the track for marshalling
            # purposes. Not the same as timing sectors (Sector 1/2/3) —
            # there are usually 18–22 marshal sectors per circuit.
            
            marshal_lights_pl = None
            marshal_sectors_pl = None
            try:
                marshal_lights = circuit_info.marshal_lights.copy()
                if {'X', 'Y'}.issubset(marshal_lights.columns):
                    marshal_lights['X'], marshal_lights['Y'] = rotate_xy(
                        marshal_lights['X'].values,
                        marshal_lights['Y'].values,
                        track_angle,
                    )
                marshal_lights['session_id'] = session_id
                marshal_lights['type'] = 'marshal_light'
                for col in ['X', 'Y', 'Z', 'Distance', 'Angle', 'Sector', 'Number']:
                    if col in marshal_lights.columns:
                        marshal_lights[col] = marshal_lights[col].astype('float64')
                    elif col in ['X', 'Y', 'Z', 'Distance']:
                        marshal_lights[col] = 0.0
                marshal_lights_pl = pl.from_pandas(marshal_lights)
                print(f"     Marshal lights: {len(marshal_lights)} points")
            except Exception as e:
                print(f"    ! Could not extract marshal lights: {e}")

            try:
                marshal_sectors = circuit_info.marshal_sectors.copy()
                if {'X', 'Y'}.issubset(marshal_sectors.columns):
                    marshal_sectors['X'], marshal_sectors['Y'] = rotate_xy(
                        marshal_sectors['X'].values,
                        marshal_sectors['Y'].values,
                        track_angle,
                    )
                marshal_sectors['session_id'] = session_id
                marshal_sectors['type'] = 'marshal_sector'
                for col in ['X', 'Y', 'Z', 'Distance', 'Angle', 'Sector', 'Number']:
                    if col in marshal_sectors.columns:
                        marshal_sectors[col] = marshal_sectors[col].astype('float64')
                    elif col in ['X', 'Y', 'Z', 'Distance']:
                        marshal_sectors[col] = 0.0
                marshal_sectors_pl = pl.from_pandas(marshal_sectors)
                print(f"     Marshal sectors: {len(marshal_sectors)} points")
            except Exception as e:
                print(f"    ! Could not extract marshal sectors: {e}")

            # Finish line markers (TWO of them, both written to the file).
            #
            # We emit two `type` values so you can pick whichever reads
            # better in Tableau:
            #
            #   type = 'finish_line_geometric'
            #     The actual start/finish stripe, derived from the layout's
            #     Distance=0 point. Geometrically correct (this IS where
            #     the timing line is on track) but on most sessions FastF1's
            #     t=0 telemetry samples place cars slightly past this point,
            #     so the marker visually appears BEHIND the field at t=0.
            #
            #   type = 'finish_line_visual'
            #     A pragmatic marker placed 50m ahead of the most-forward
            #     car at t=0 along the racing line. Always renders in
            #     front of the grid in the animation, which is what most
            #     dashboard viewers expect to see.
            finish_geometric_pl = None
            finish_visual_pl = None
            try:
                # Geometric: the actual stripe (Distance=0 on the layout)
                stripe_idx = layout['Distance'].idxmin()
                stripe = layout.iloc[stripe_idx]
                finish_geometric = pd.DataFrame([{
                    'X': float(stripe['X']),
                    'Y': float(stripe['Y']),
                    'Z': float(stripe['Z']),
                    'Distance': float(stripe['Distance']),
                    'Sector': float(stripe['Sector']) if 'Sector' in stripe else 1.0,
                    'session_id': session_id,
                    'type': 'finish_line_geometric',
                }])
                finish_geometric_pl = pl.from_pandas(finish_geometric)

                # Visual: ahead of the most-forward car at t=0.
                # Gather all drivers' t=0 positions (rotated to layout frame).
                t0_positions = []
                for driver in session.drivers:
                    try:
                        d_laps = session.laps.pick_drivers(driver)
                        if d_laps.empty:
                            continue
                        d_pos = d_laps.get_pos_data()
                        if d_pos.empty or 'SessionTime' not in d_pos.columns:
                            continue
                        earliest = d_pos.sort_values('SessionTime').iloc[0]
                        ex, ey = rotate_xy(
                            np.array([float(earliest['X'])]),
                            np.array([float(earliest['Y'])]),
                            track_angle,
                        )
                        t0_positions.append((float(ex[0]), float(ey[0])))
                    except Exception:
                        continue

                # Filter FastF1 stuck-coordinate samples (same X,Y shared
                # by 5+ drivers means frozen feed).
                if t0_positions:
                    keys = [(round(p[0]), round(p[1])) for p in t0_positions]
                    counts = pd.Series(keys).value_counts()
                    stuck = set(counts[counts >= 5].index)
                    t0_positions = [p for p, k in zip(t0_positions, keys)
                                    if k not in stuck]

                # Project each t=0 car onto layout's Distance axis. Pick
                # the highest "forward" Distance, ignoring wraparound
                # cars (which are already behind the line).
                lap_len = float(layout['Distance'].max())
                most_forward_dist = 0.0
                if t0_positions:
                    layout_xy = layout[['X', 'Y']].values
                    layout_dist = layout['Distance'].values
                    for px, py in t0_positions:
                        d2 = ((layout_xy[:, 0] - px) ** 2
                              + (layout_xy[:, 1] - py) ** 2)
                        nearest_dist = float(layout_dist[d2.argmin()])
                        # Treat last 10% of lap as wraparound (already
                        # past the line) — skip those.
                        if nearest_dist > 0.9 * lap_len:
                            continue
                        if nearest_dist > most_forward_dist:
                            most_forward_dist = nearest_dist

                target_dist = most_forward_dist + 50.0
                if target_dist > lap_len:
                    target_dist = target_dist - lap_len

                marker_idx = (layout['Distance'] - target_dist).abs().idxmin()
                marker = layout.iloc[marker_idx]
                finish_visual = pd.DataFrame([{
                    'X': float(marker['X']),
                    'Y': float(marker['Y']),
                    'Z': float(marker['Z']),
                    'Distance': float(marker['Distance']),
                    'Sector': float(marker['Sector']) if 'Sector' in marker else 1.0,
                    'session_id': session_id,
                    'type': 'finish_line_visual',
                }])
                finish_visual_pl = pl.from_pandas(finish_visual)

                print(f"     Finish lines: geometric @ Distance=0, "
                      f"visual @ Distance={target_dist:.0f}m "
                      f"({len(t0_positions)} t=0 cars used)")
            except Exception as e:
                print(f"    ! Could not derive finish lines: {e}")

            # Combine everything into one circuit_layout file so all
            # spatial markers travel together. Tableau filters by `type`.
            # Combine everything into one circuit_layout file so all
            # spatial markers travel together. Tableau filters by `type`.
            parts = [layout_pl]
            if corners_pl is not None:
                parts.append(corners_pl)
            if marshal_lights_pl is not None:
                parts.append(marshal_lights_pl)
            if marshal_sectors_pl is not None:
                parts.append(marshal_sectors_pl)
            if finish_geometric_pl is not None:
                parts.append(finish_geometric_pl)
            if finish_visual_pl is not None:
                parts.append(finish_visual_pl)
            combined = pl.concat(parts, how='diagonal') if len(parts) > 1 else layout_pl

            self._write_csv(combined, self.output_dir / f"{session_id}_circuit_layout.csv")
            print(f"  -> Circuit layout saved ({len(layout):,} track points)")
            return layout_pl

        except Exception as e:
            print(f"  X Error extracting circuit layout: {str(e)}")
            import traceback; traceback.print_exc()
            return None

    def _generate_animated_circuit(self, session, circuit_pl, session_id):
        """
        Time-expanded circuit file for Tableau Page Animations.
        Cross-joins the (already-rotated) track shape with a 1Hz time grid
        carrying the current flag colour at every second.
        """
        try:
            print("  → Generating animated circuit file (may take a moment)...")

            try:
                t0 = (session.laps[session.laps['LapNumber'] == 1]
                      ['LapStartTime'].min().total_seconds())
            except Exception:
                t0 = session.laps['LapStartTime'].min().total_seconds()

            race_duration = session.laps['Time'].max().total_seconds()
            t_end = t0 + race_duration + 120

            print(f"     Race start: {t0:.1f}s | Duration: {race_duration:.1f}s")

            session_times = np.arange(int(t0), int(t_end), 1)
            time_grid = pl.DataFrame({
                'SessionTime_seconds': session_times,
                'Time_seconds': session_times - t0,
            }).with_columns(pl.lit(session_id).alias('session_id'))

            if not hasattr(session, 'track_status') or session.track_status is None:
                print("    ⚠ No track status found, skipping animation.")
                return

            status_df = pl.from_pandas(session.track_status).with_columns([
                pl.col('Time').dt.total_seconds().alias('SessionTime_seconds'),
            ]).select(['SessionTime_seconds', 'Status'])

            status_timeline = (
                time_grid.sort('SessionTime_seconds')
                .join_asof(
                    status_df.sort('SessionTime_seconds'),
                    on='SessionTime_seconds',
                    strategy='backward',
                )
                .with_columns([
                    pl.col('Status')
                      .fill_null(pl.lit('1'))
                      .cast(pl.Utf8)
                      .replace(STATUS_MAP, default='Track Clear')
                      .alias('Flag_Color'),
                ])
                .drop('Status')
            )

            circuit_lite = circuit_pl[::3].with_columns(
                pl.lit(session_id).alias('session_id')
            )

            animated = status_timeline.join(
                circuit_lite, on='session_id', how='inner',
            )

            output_file = self.output_dir / f"{session_id}_circuit_animated.csv"
            # Route via _write_csv so the BigQuery loader (if configured)
            # picks it up. Without this the data is written to disk only,
            # bypassing the BQ load entirely.
            self._write_csv(animated, output_file)
            print(f"  → Animated circuit saved ({animated.height // 1000}k rows)")

        except Exception as e:
            print(f"  ✗ Error generating animated circuit: {str(e)}")

    # ── Non-coordinate extractions ────────────────────────────────────────────

    def _extract_session_info(self, session, session_id):
        try:
            info = {
                'session_id': session_id,
                'year': session.event['EventDate'].year,
                'round': session.event.get('RoundNumber', None),
                'country': session.event['Country'],
                'location': session.event['Location'],
                'event_name': session.event['EventName'],
                'event_date': str(session.event['EventDate']),
                'event_format': session.event['EventFormat'],
                'session_name': session.name,
                'session_date': str(session.date),
                'circuit_key': session.session_info.get('Meeting', {})
                                    .get('Circuit', {}).get('Key', None),
                'circuit_short_name': session.session_info.get('Meeting', {})
                                          .get('Circuit', {}).get('ShortName', None),
                'total_laps': session.total_laps,
                'session_start_time': str(session.session_start_time)
                                      if session.session_start_time else None,
                't0_date': str(session.t0_date) if session.t0_date else None,
            }
            df_pl = pl.DataFrame([info])
            self._write_csv(df_pl, self.output_dir / f"{session_id}_session_info.csv")
            print(f"  → Session info saved")
        except Exception as e:
            print(f"  ✗ Error extracting session info: {str(e)}")

    def _extract_laps_data(self, session, session_id):
        try:
            laps = session.laps.copy()
            if laps.empty:
                print(f"  ⚠ No lap data available")
                return
            laps['session_id'] = session_id
            laps['year'] = session.event['EventDate'].year
            laps['event_name'] = session.event['EventName']
            laps['session_name'] = session.name
            for col in ['LapStartDate']:
                if col in laps.columns:
                    laps[col] = laps[col].astype(str)
            laps = laps.reset_index(drop=True)
            df_pl = self._pandas_to_polars(laps)
            self._write_csv(df_pl, self.output_dir / f"{session_id}_laps.csv")
            print(f"  → Laps data saved ({len(laps)} laps)")
        except Exception as e:
            print(f"  ✗ Error extracting laps: {str(e)}")

    def _extract_results_data(self, session, session_id):
        try:
            results = session.results.copy()
            if results.empty:
                print(f"  ⚠ No results data available")
                return
            results['session_id'] = session_id
            results['year'] = session.event['EventDate'].year
            results['event_name'] = session.event['EventName']
            results['session_name'] = session.name
            df_pl = self._pandas_to_polars(results)
            self._write_csv(df_pl, self.output_dir / f"{session_id}_results.csv")
            print(f"  → Results data saved")
        except Exception as e:
            print(f"  ✗ Error extracting results: {str(e)}")

    def _extract_weather_data(self, session, session_id):
        try:
            weather = session.weather_data.copy()
            if weather.empty:
                print(f"  ⚠ No weather data available")
                return
            weather['session_id'] = session_id
            weather['year'] = session.event['EventDate'].year
            weather['event_name'] = session.event['EventName']
            weather['session_name'] = session.name
            weather = weather.reset_index()
            df_pl = self._pandas_to_polars(weather)
            self._write_csv(df_pl, self.output_dir / f"{session_id}_weather.csv")
            print(f"  → Weather data saved")
        except Exception as e:
            print(f"  ✗ Error extracting weather: {str(e)}")

    def _extract_track_status(self, session, session_id):
        try:
            ts = session.track_status.copy()
            if ts.empty:
                return
            ts['session_id'] = session_id
            ts['year'] = session.event['EventDate'].year
            ts['event_name'] = session.event['EventName']
            ts['session_name'] = session.name
            ts = ts.reset_index()
            df_pl = self._pandas_to_polars(ts)
            if isinstance(df_pl, pl.DataFrame):
                df_pl = df_pl.with_columns(
                    pl.col('Status').cast(pl.Utf8)
                      .replace(STATUS_MAP, default='Track Clear')
                      .alias('StatusText')
                )
            self._write_csv(df_pl, self.output_dir / f"{session_id}_track_status.csv")
            print(f"  → Track status saved")
        except Exception as e:
            print(f"  ✗ Error extracting track status: {str(e)}")

    def _extract_session_status(self, session, session_id):
        try:
            status = session.session_status.copy()
            if status.empty:
                return
            status['session_id'] = session_id
            status['year'] = session.event['EventDate'].year
            status['event_name'] = session.event['EventName']
            status['session_name'] = session.name
            status = status.reset_index()
            df_pl = self._pandas_to_polars(status)
            self._write_csv(df_pl, self.output_dir / f"{session_id}_session_status.csv")
            print(f"  → Session status saved")
        except Exception as e:
            print(f"  ✗ Error extracting session status: {str(e)}")

    def _extract_race_control_messages(self, session, session_id):
        try:
            messages = session.race_control_messages.copy()
            if messages.empty:
                return
            messages['session_id'] = session_id
            messages['year'] = session.event['EventDate'].year
            messages['event_name'] = session.event['EventName']
            messages['session_name'] = session.name
            if 'Date' in messages.columns:
                messages['Date'] = messages['Date'].astype(str)
            messages = messages.reset_index()
            df_pl = self._pandas_to_polars(messages)
            self._write_csv(df_pl, self.output_dir / f"{session_id}_race_control.csv")
            print(f"  → Race control messages saved")
        except Exception as e:
            print(f"  ✗ Error extracting race control messages: {str(e)}")

    # ── Radio scraping ────────────────────────────────────────────────────────

    def _extract_radio_data(self, session, session_id, enable_radio):
        if not enable_radio:
            return
        if not PLAYWRIGHT_AVAILABLE:
            print("  ⚠ playwright not installed — radio scraping skipped")
            return

        try:
            print(f"  → Scraping radio transcripts...")
            raw_data = asyncio.run(self._scrape_radio_async(session))
            if not raw_data:
                print("  ⚠ No radio data found for this session")
                return

            df = pd.DataFrame(raw_data)
            df['session_id']   = session_id
            df['year']         = session.event['EventDate'].year
            df['event_name']   = session.event['EventName']
            df['session_name'] = session.name

            initial_count = len(df)
            df = self._clean_radio_transcripts(df)
            removed = initial_count - len(df)
            print(f"  → Radio cleaning: {initial_count} → {len(df)} rows "
                  f"({removed} hallucination(s) removed)")

            df = (df.sort_values(['session_id', 'driver', 'time'], kind='stable')
                    .reset_index(drop=True))
            df['message_index'] = (df.groupby(['session_id', 'driver'])
                                     .cumcount() + 1)

            df_pl = self._pandas_to_polars(df)
            self._write_csv(df_pl, self.output_dir / f"{session_id}_radio.csv")
            print(f"  → Radio transcripts saved ({len(df)} messages)")

        except Exception as e:
            print(f"  ✗ Error extracting radio transcripts: {str(e)}")
            import traceback; traceback.print_exc()

    async def _scrape_radio_async(self, session):
        year         = session.event['EventDate'].year
        event_name   = session.event['EventName']
        session_type = session.name

        async with async_playwright() as p:
            browser = await p.chromium.launch(headless=True)
            page    = await browser.new_page()

            archive_url = f"{RADIO_BASE_URL}/archive"
            try:
                await page.goto(archive_url, timeout=15_000)
                await page.wait_for_selector('a[href^="/archive/"]', timeout=10_000)
            except Exception as e:
                print(f"    ✗ Cannot reach archive index: {e}")
                await browser.close()
                return []

            all_links = await page.query_selector_all('a[href^="/archive/"]')
            site_session_id = None
            for el in all_links:
                href = (await el.get_attribute("href")) or ""
                m = _RADIO_SESSION_HREF.match(href)
                if not m:
                    continue
                text = (await el.inner_text()).strip()
                if self._radio_session_matches(text, year, event_name, session_type):
                    site_session_id = m.group(1)
                    print(f"    ✓ Matched '{text}' → /archive/{site_session_id}")
                    break

            if site_session_id is None:
                print(f"    ⚠ Session not in archive ({year} {event_name} – {session_type})")
                await browser.close()
                return []

            session_url = f"{RADIO_BASE_URL}/archive/{site_session_id}"
            try:
                await page.goto(session_url, timeout=15_000)
                await page.wait_for_selector(
                    f'a[href^="/archive/{site_session_id}/"]', timeout=10_000
                )
            except Exception as e:
                print(f"    ✗ Cannot load session page: {e}")
                await browser.close()
                return []

            driver_selector = f'a[href^="/archive/{site_session_id}/"]'
            driver_elements = await page.query_selector_all(driver_selector)

            driver_list = []
            seen_urls   = set()
            for el in driver_elements:
                href = (await el.get_attribute("href")) or ""
                if href in seen_urls:
                    continue
                seen_urls.add(href)
                name = (await el.inner_text()).strip()
                driver_list.append({"name": name, "url": f"{RADIO_BASE_URL}{href}"})

            if not driver_list:
                print(f"    ⚠ No driver links found on session page")
                await browser.close()
                return []

            print(f"    Found {len(driver_list)} driver(s)")

            all_data = []
            for driver in driver_list:
                print(f"    Scraping: {driver['name']}...")
                try:
                    await page.goto(driver['url'], timeout=15_000)
                except Exception as e:
                    print(f"      ✗ Network error, skipping {driver['name']}: {e}")
                    continue

                try:
                    await page.wait_for_selector('div.grow.mr-2', timeout=5_000)
                except Exception:
                    print(f"      No radio data for {driver['name']}")
                    continue

                rows = await page.query_selector_all(
                    'div.flex-col-reverse.sm\\:flex-col > div'
                )
                for row in rows:
                    timestamp_el = await row.query_selector('span.timestamp')
                    text_el      = await row.query_selector('div.grow.mr-2')
                    if timestamp_el and text_el:
                        msg = (await text_el.inner_text()).strip()
                        if "No transcript available" not in msg:
                            all_data.append({
                                "driver": driver['name'],
                                "time":   (await timestamp_el.inner_text()).strip(),
                                "text":   msg,
                            })

            await browser.close()
            return all_data

    def _radio_session_matches(self, link_text, year, event_name, session_type):
        if str(year) not in link_text:
            return False
        location_keyword = event_name.split()[0]
        if location_keyword not in link_text:
            return False
        if session_type == 'Race':
            return ' - ' not in link_text
        if session_type == 'Sprint':
            return ('Sprint' in link_text
                    and 'Qualifying' not in link_text
                    and 'Shootout' not in link_text)
        if session_type in ('Sprint Qualifying', 'Sprint Shootout'):
            return ('Sprint Qualifying' in link_text
                    or 'Sprint Shootout' in link_text)
        return f'- {session_type}' in link_text

    def _clean_radio_transcripts(self, df):
        text_series = df['text'].astype(str).str.lower()
        phrase_mask = text_series.apply(
            lambda x: any(phrase in x for phrase in RADIO_BAD_PHRASES)
        )
        loop_mask = df['text'].astype(str).apply(
            lambda x: bool(RADIO_LOOP_PATTERN.search(x))
        )
        bad_mask = phrase_mask | loop_mask
        return df[~bad_mask].reset_index(drop=True)


# ── Entry point ────────────────────────────────────────────────────────────────

def main():
    """Legacy entry point — still works for ad-hoc full-season CSV extraction."""
    extractor = F1DataExtractor(output_dir='f1_tableau_data')
    print("=" * 60)
    print("EXTRACTING F1 SEASON DATA (legacy CSV mode)")
    print("=" * 60)
    extractor.extract_full_season(2026, sessions=['R'])


if __name__ == "__main__":
    main()