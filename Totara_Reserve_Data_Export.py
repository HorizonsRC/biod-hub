"""
Totara_Reserve_Data_Export.py
=============================
Pulls data for two Tōtara Reserve dashboards:

  1. river-management.html — LAWA swim quality + Horizons river level
       LAWA recreational water quality (E.coli + Cyanobacteria), site hrc-10013.
       Horizons EnviroData Hilltop proxy — Stage/Flow for Totara Reserve & Piripiri.

  2. predator-control.html + pest-animal-header.html — Predator control programme
       Features are selected by a live intersect against the Tōtara Reserve
       polygon (HRC Icon Sites layer, SiteName = 'Totara Reserve').
       Animal Pest Control layer (AGOL) — trap inventory + catches by FY.
       PC_Possum_Control_Layer_2025 (AGOL) — possum bait stations + fills by FY.
       Tracking tunnel spreadsheets (config.TOTARA_TTI_RAW_XLSX, TOTARA_TTI_XLSX) — TTI.
       PCO data requires the ArcGIS Pro Python environment (arcgis SDK, SSO auth).

  3. pest-plant-header/-control/-legend.html — Pest plant control (contractor data)

  4. biodiversity.html — public sightings and bat monitoring (--only bio)
       eBird hotspots (EBIRD_HOTSPOTS) — species lists + checklists reporting them.
       iNaturalist place 208780 — research-grade birds, plants, insects, fungi.
       Bat detector exports (config.TOTARA_BAT_CSV_GLOB) — one file per survey.
       Five-minute bird counts (config.TOTARA_5MBC_XLSX, plus TOTARA_5MBC_EXTRA
       for seasons the master sheet has not taken in yet) — spring surveys,
       yearly totals and the per-species trends.
       Tracking tunnel spreadsheets — the rat index shown beside the trends.
       No ArcGIS needed.

  5. campground.html — guest numbers from Newbook bookings (--only camp)
       Counts only: dates, site category and age group are kept from each
       booking; guest details and money are dropped on arrival. No ArcGIS needed.

Marker comments in river-management.html:
    /* SWIM_DATA_START */  /* SWIM_DATA_END */
    /* RIVER_DATA_START */ /* RIVER_DATA_END */

Marker comments in predator-control.html and pest-animal-header.html:
    /* PCO_DATA_START */   /* PCO_DATA_END */

Usage (ArcGIS Pro Python environment):
    python Totara_Reserve_Data_Export.py

LAWA data is cached in data/lawa/ and refreshed when older than CACHE_MAX_AGE_DAYS.
"""

import io
import json
import logging
import re
import sys
import time
import datetime
from collections import Counter
from pathlib import Path
import xml.etree.ElementTree as ET

import requests
import numpy as np
import pandas as pd

# ── Config ────────────────────────────────────────────────────────────────────
try:
    import config
except ImportError:
    config = None  # PCO section will warn and skip; LAWA/river sections unaffected

# ── Paths ─────────────────────────────────────────────────────────────────────
HERE          = Path(__file__).parent
HTML_PATH     = HERE / "html" / "totara-reserve" / "river-management.html"
# The pest animal page is two embeds sharing one data block: the header strip
# and the full-width page beneath it (no map on that ExB page).
PCO_HTML_PATHS = [
    HERE / "html" / "totara-reserve" / name
    for name in ("pest-animal-header.html", "predator-control.html")
]
# The pest plant page is three embeds sharing one data block: the header strip,
# the charts panel beside the map, and the legend floated over the map.
PEST_PLANT_HTML_PATHS = [
    HERE / "html" / "totara-reserve" / name
    for name in ("pest-plant-header.html", "pest-plant-control.html", "pest-plant-legend.html")
]
CACHE_DIR     = HERE / "data" / "lawa"
CACHE_DIR.mkdir(parents=True, exist_ok=True)

# ── Logging ───────────────────────────────────────────────────────────────────
LOG_DIR = HERE / "logs" / "totara-reserve"
LOG_DIR.mkdir(parents=True, exist_ok=True)
log_path = LOG_DIR / f"totara_reserve_{datetime.datetime.now():%Y%m%d_%H%M%S}.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.FileHandler(log_path, encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)
log = logging.getLogger(__name__)

# ── Constants ─────────────────────────────────────────────────────────────────
LAWA_DOWNLOAD_PAGE = "https://www.lawa.org.nz/download-data"
LAWA_BASE_URL      = "https://www.lawa.org.nz"
LAWA_SITE_ID       = "hrc-10013"
CACHE_MAX_AGE_DAYS = 7
HISTORY_ROWS       = 12   # how many recent readings to include in history

# LAWA live API — supplements Excel with current-season status
LAWA_SWIMSITES_URL  = "https://www.lawa.org.nz/umbraco/api/mapservice/swimsites"
LAWA_SWIMSITE_PAGE  = "/explore-data/manawatu-whanganui-region/swimming/pohangina-river-at-totara-reserve/swimsite"
LAWA_LIVE_SITE_CODE = "HRC-10013"  # Code field in mapservice/swimsites response

# Horizons EnviroData Hilltop proxy — returns real-time telemetry; public access confirmed.
# Direct hilltopserver.horizons.govt.nz/data.hts returns "No data" for all sites publicly;
# the envirodata.horizons.govt.nz/api/hilltop proxy serves the same data without restrictions.
HILLTOP_URL   = "https://envirodata.horizons.govt.nz/api/hilltop"
TOTARA_SITE   = "Pohangina at Totara Reserve"
PIRIPIRI_SITE = "Pohangina at Piripiri"
STAGE_MEAS    = "Stage [Water Level]"  # mm — divide by 1000 for metres
FLOW_MEAS     = "Flow [Water Level]"   # L/s — divide by 1000 for m³/s; Totara Reserve has no rating curve

# ── PCO / Predator Control constants ──────────────────────────────────────────
TRAP_SERVICE_URL = getattr(config, "TRAP_SERVICE_URL", None) if config else None
TRAP_LAYER_ID    = getattr(config, "TRAP_LAYER_ID",    0)    if config else 0
INSP_TABLE_ID    = getattr(config, "INSP_TABLE_ID",    1)    if config else 1

CATCH_SPECIES = ["Cat", "Ferret", "Hedgehog", "Mouse", "Rabbit",
                 "Rat", "Stoat", "Possum", "Weasel"]

# Rodent TTI — local SharePoint-synced Excel. The path is per-machine and holds a
# user home directory, so it lives in the gitignored config.py rather than here.
_tti_path = getattr(config, "TOTARA_TTI_XLSX", None) if config else None
TTI_EXCEL_PATH = Path(_tti_path) if _tti_path else None

# Possum Bait Station layer (PC_Possum_Control_Layer_2025)
# Layer 0 = Bait Station features, layer 1 = Points of Interest, table 2 = Inspection
POSSUM_SERVICE_URL   = "https://services1.arcgis.com/VuN78wcRdq1Oj69W/arcgis/rest/services/PC_Possum_Control_Layer_2025/FeatureServer"
POSSUM_BAIT_LAYER_ID = 0
POSSUM_INSP_LAYER_ID = 2

# Tōtara Reserve boundary — queried from HRC Icon Sites layer at runtime. Traps and
# possum bait stations are selected by a live intersect against this polygon
# (plus TRAP_BUFFER_M / BAIT_BUFFER_M below).
ICON_SITES_URL      = "https://services1.arcgis.com/VuN78wcRdq1Oj69W/arcgis/rest/services/HRC_Icon_Sites_Projects/FeatureServer"
ICON_SITES_LAYER_ID = 0
TOTARA_SITE_NAME    = "Totara Reserve"

# Traps within this distance of the reserve boundary count as reserve traps — the
# trap lines run along and just outside the edge.
TRAP_BUFFER_M = 200

# Possum bait stations: the reserve's own stations (PCO 'Totara'), still in use,
# within 50 m of the boundary. Same rule as the catch map app (trap-catches.html).
BAIT_BUFFER_M = 50
BAIT_WHERE    = "PCOName = 'Totara' AND Status NOT IN ('Error', 'Removed')"

# Pest plant contractor data — Tōtara_Reserve_Contractor_Data, a separate service
# from the icon sites' BioD contractor item. Layer 1 = waypoints (one row per weed
# location), layer 2 = polylines (GPS tracks walked). Both already hold only this
# site (SiteID 'Man240'), so no spatial or site filter is needed.
PEST_PLANT_ITEM_ID      = "f865a454aaa645a6a2f88a07add7f12c"
PEST_PLANT_POINTS_LAYER = 1
PEST_PLANT_TRACKS_LAYER = 2
# Tōtara Reserve web map. Species colours, the size key and the layer titles are
# read from its symbology so the dashboard always matches what the map draws.
TOTARA_WEBMAP_ID        = "e3d60ce2a731408f9e25126fc4e2ef7d"

# Biodiversity page — public sightings plus the bat monitoring exports.
BIO_HTML_PATH   = HERE / "html" / "totara-reserve" / "biodiversity.html"
EBIRD_API_KEY   = getattr(config, "EBIRD_API_KEY", None) if config else None
EBIRD_URL       = "https://api.ebird.org/v2"
# Both hotspots sit inside iNaturalist's Tōtara Reserve place. Pohangina Valley
# East is a roadside pin, so it carries more farmland birds than Fern Walk.
EBIRD_HOTSPOTS  = {"L2898183": "Tōtara Reserve – Fern Walk",
                   "L4137184": "Pohangina Valley East"}
INAT_URL        = "https://api.inaturalist.org/v1"
INAT_PLACE_ID   = 208780   # inaturalist.org/places/totara-reserve-nz
INAT_NZ_PLACE   = 6803     # New Zealand — establishment means and threat status
# Only photos under these licences are shown, each with its credit line.
INAT_OPEN_LICENCES = "cc0,cc-by,cc-by-nc,cc-by-sa,cc-by-nd,cc-by-nc-sa,cc-by-nc-nd"
# Local data files live in the gitignored Data folder, so their paths are kept in
# config.py rather than here: this repository is public.
# One file per survey, exported from the bat detector platform.
BAT_CSV_GLOB    = getattr(config, "TOTARA_BAT_CSV_GLOB", None) if config else None
# Five-minute bird counts (5MBC), Biodiversity team spring surveys. One row per
# species per count; the newer surveys also list the species that weren't seen, as 0.
FIVE_MBC_XLSX   = getattr(config, "TOTARA_5MBC_XLSX", None) if config else None
FIVE_MBC_SHEET  = getattr(config, "TOTARA_5MBC_SHEET", 0) if config else 0
# Workbooks holding seasons the master sheet has not taken in yet — every sheet is
# read, and a year the master already has is skipped, so once a season is merged
# into the master the extra file quietly stops contributing.
FIVE_MBC_EXTRA_XLSX = (getattr(config, "TOTARA_5MBC_EXTRA", None) if config else None) or []
# Comparison (control) sites counted the same way outside the reserve. Kept apart from the reserve figures entirely: shown beside
# them, never averaged into them or into the reserve's fitted trend. The site name
# comes from the workbook's Site column.
FIVE_MBC_CONTROL_XLSX = (getattr(config, "TOTARA_5MBC_CONTROL", None) if config else None) or []
# Baiting operations and events marked along the foot of the trend charts.
PEST_OPS_XLSX  = getattr(config, "TOTARA_PEST_OPS_XLSX", None) if config else None
PEST_OPS_SHEET = getattr(config, "TOTARA_PEST_OPS_SHEET", 0) if config else 0
# Anything else in the treatment column is taken to be a baiting operation.
PEST_EVENT_WORDS = ("cyclone", "flood", "storm", "slip", "fire", "drought", "closure")
# Events the baiting workbook does not record, because they are not pest operations.
# Hand maintained — the campground page carries the same ones in its own list.
TOTARA_EXTRA_EVENTS = [
    ("2026-02-15", "Flood"),     # reserve closed seven days; Kahikatea shut for the season
]
# Transect comes from the station code. The counts are reported per transect, so a
# station that matches none of these is left out of the trend figures with a warning.
FIVE_MBC_TRANSECTS = {"FW": "Fern Walk", "PF": "Petifar Walk",
                      "TRNT": "Tōtara Nature Trail"}
# The Biodiversity team's own analysis divides by a fixed 26 rather than the number
# of stations on the transect. Kept as theirs: the dashboard reproduces their
# figures, it does not recalculate them.
FIVE_MBC_SE_DIVISOR = 26
# The species they publish a trend chart for. Titipounamu has no records since the
# 2021 restart and its chart is an empty frame in their outputs too.
FIVE_MBC_TREND_SPECIES = ["kereru", "bellbird", "kingfisher", "fantail", "whitehead",
                          "grey warbler", "silvereye", "rifleman", "tui"]
# The sheet's Status column is blank before 2018 and the names vary between
# observers, so every name is mapped here: key -> (te reo, English, status).
FIVE_MBC_BIRDS = {
    "tui":                ("Tūī", None, "native"),
    "silvereye":          ("Tauhou", "Silvereye", "native"),
    "grey warbler":       ("Riroriro", "Grey warbler", "native"),
    "bellbird":           ("Korimako", "Bellbird", "native"),
    "kereru":             ("Kererū", None, "native"),
    "fantail":            ("Pīwakawaka", "Fantail", "native"),
    "whitehead":          ("Pōpokotea", "Whitehead", "native"),
    "shining cuckoo":     ("Pīpīwharauroa", "Shining cuckoo", "native"),
    "kingfisher":         ("Kōtare", "Kingfisher", "native"),
    "tomtit":             ("Miromiro", "Tomtit", "native"),
    "paradise shelduck":  ("Pūtangitangi", "Paradise shelduck", "native"),
    "spur-winged plover": (None, "Spur-winged plover", "native"),
    "welcome swallow":    ("Warou", "Welcome swallow", "native"),
    "falcon":             ("Kārearea", "NZ falcon", "native"),
    "harrier":            ("Kāhu", "Swamp harrier", "native"),
    "morepork":           ("Ruru", "Morepork", "native"),
    "pied stilt":         ("Poaka", "Pied stilt", "native"),
    "black-backed gull":  ("Karoro", "Black-backed gull", "native"),
    "black-billed gull":  ("Tarāpuka", "Black-billed gull", "native"),
    "red-billed gull":    ("Tarāpunga", "Red-billed gull", "native"),
    "black shag":         ("Kawau", "Black shag", "native"),
    "white-faced heron":  (None, "White-faced heron", "native"),
    "rifleman":           ("Tītitipounamu", "Rifleman", "native"),
    "kaka":               ("Kākā", None, "native"),
    "pukeko":             ("Pūkeko", None, "native"),
    "chaffinch":          (None, "Chaffinch", "introduced"),
    "blackbird":          (None, "Blackbird", "introduced"),
    "goldfinch":          (None, "Goldfinch", "introduced"),
    "greenfinch":         (None, "Greenfinch", "introduced"),
    "redpoll":            (None, "Redpoll", "introduced"),
    "eastern rosella":    (None, "Eastern rosella", "introduced"),
    "song thrush":        (None, "Song thrush", "introduced"),
    "magpie":             (None, "Magpie", "introduced"),
    "starling":           (None, "Starling", "introduced"),
    "pheasant":           (None, "Pheasant", "introduced"),
    "dunnock":            (None, "Dunnock", "introduced"),
    "house sparrow":      (None, "House sparrow", "introduced"),
    "cockatoo":           (None, "Sulphur-crested cockatoo", "introduced"),
    "yellowhammer":       (None, "Yellowhammer", "introduced"),
    "skylark":            (None, "Skylark", "introduced"),
    "mallard":            (None, "Mallard", "introduced"),
    "rock pigeon":        (None, "Rock pigeon", "introduced"),
    "california quail":   (None, "California quail", "introduced"),
}
FIVE_MBC_ALIASES = {
    "new zealand pigeon, kereru": "kereru",
    "north island fantail": "fantail",
    "new zealand kingfisher": "kingfisher",
    "north island tomtit": "tomtit",
    "pied tomtit": "tomtit",
    "new zealand falcon": "falcon",
    "bush falcon": "falcon",
    "swamp harrier": "harrier",
    "southern black-backed gull": "black-backed gull",
    "australian magpie": "magpie",
    "common pheasant": "pheasant",
    "sulphur-crested cockatoo": "cockatoo",
    "morepork/ruru": "morepork",
}
# Less common birds kept in the page's top list when space runs short (rows lower
# down are dropped first). Only shown if at least one was counted that spring.
FIVE_MBC_WATCH = ["whitehead", "kaka"]
# Counted in the sheet but not identified to a species — left out of the split.
FIVE_MBC_UNIDENTIFIED = {"unknown", "unidentified", "unknown identification",
                         "finch sp.", "duck, (grey or mallard)"}

# Campground page — guest numbers from the Newbook booking system (REST API).
# The credentials file is gitignored and its values are never logged. Bookings
# arrive with guest names, contact details and money; only CAMP_KEEP survives.
CAMP_HTML_PATH    = HERE / "html" / "totara-reserve" / "campground.html"
NEWBOOK_CREDS     = HERE / "Data" / "Totara-Reserve" / "newbook_credentials.json"
NEWBOOK_URL       = "https://api.newbook.cloud/rest/"
CAMP_FIRST_SEASON = 2021   # 21-22, the first season in Newbook
CAMP_KEEP = ("booking_id", "booking_status", "booking_arrival", "booking_departure",
             "category_name", "booking_adults", "booking_children", "booking_infants")
# Newbook's three guest counts are the campground's charging age groups:
# adults, children 5-18 and children under 5. Matched to the manual export.
CAMP_AGES = {"adults": "booking_adults", "children": "booking_children",
             "infants": "booking_infants"}
CAMP_SKIP_STATUS = ("cancel", "no show", "no_show", "quote", "waitlist")
# sites_list only returns the sites there now, so sites since taken out are
# added back for the nights they were open: (category, count, open from, closed on).
# 6 Kahikatea non-powered removed 6 Aug 2026 after flood damage and slips (26 → 20).
CAMP_REMOVED_SITES = [("Kahikatea non-powered", 6, "2021-07-01", "2026-08-06")]
# Nights sites could not be booked, left out of occupancy: (from, to inclusive,
# categories or None for all). Same events as EVENTS in campground.html.
CAMP_CLOSURES = [
    ("2026-02-15", "2026-02-21", None),   # extreme weather, reserve closed seven days
    ("2026-02-22", "2026-06-30", ("Kahikatea non-powered", "Kahikatea powered")),  # Kahikatea shut rest of season
]

SESSION = requests.Session()
SESSION.headers.update({"User-Agent": "BioD-Hub/1.0 (HorizonsRC; internal dashboard)"})


# ── LAWA helpers ──────────────────────────────────────────────────────────────

def _find_lawa_excel_url() -> str:
    """Scrape the LAWA download page to find the current recreational WQ URL."""
    log.info("Fetching LAWA download page...")
    resp = SESSION.get(LAWA_DOWNLOAD_PAGE, timeout=30)
    resp.raise_for_status()
    # Match href containing "recreational-water-quality" and ending in .xlsx
    matches = re.findall(
        r'href=["\']([^"\']*recreational-water-quality[^"\']*\.xlsx)["\']',
        resp.text,
        re.IGNORECASE,
    )
    if not matches:
        raise RuntimeError(
            "Could not find recreational water quality download link on "
            f"{LAWA_DOWNLOAD_PAGE}. LAWA may have changed the page structure."
        )
    url = matches[0]
    if url.startswith("/"):
        url = LAWA_BASE_URL + url
    log.info(f"Found LAWA Excel URL: {url}")
    return url


def _download_lawa_excel(url: str) -> Path:
    """Download LAWA Excel to cache, return local path."""
    log.info(f"Downloading LAWA Excel ({url})...")
    resp = SESSION.get(url, timeout=120)
    resp.raise_for_status()
    filename = f"lawa_rwq_{datetime.datetime.now():%Y%m%d}.xlsx"
    path = CACHE_DIR / filename
    path.write_bytes(resp.content)
    log.info(f"Saved to {path} ({len(resp.content) / 1024:.0f} kB)")
    return path


def _get_lawa_dataframe() -> pd.DataFrame:
    """Return the monitoring data sheet as a DataFrame, using cache if fresh."""
    cached = sorted(CACHE_DIR.glob("lawa_rwq_*.xlsx"), reverse=True)
    if cached:
        age = datetime.datetime.now() - datetime.datetime.fromtimestamp(
            cached[0].stat().st_mtime
        )
        if age.days < CACHE_MAX_AGE_DAYS:
            log.info(f"Using cached file: {cached[0].name} ({age.days}d old)")
            xlsx_path = cached[0]
        else:
            log.info(f"Cache stale ({age.days}d) — refreshing...")
            xlsx_path = _download_lawa_excel(_find_lawa_excel_url())
    else:
        xlsx_path = _download_lawa_excel(_find_lawa_excel_url())

    xl = pd.ExcelFile(xlsx_path)
    # Sheet name contains year range and changes annually — detect dynamically
    sheet = next((s for s in xl.sheet_names if "MonitoringData" in s), None)
    if sheet is None:
        raise RuntimeError(
            f"No MonitoringData sheet found. Available sheets: {xl.sheet_names}"
        )
    log.info(f"Reading sheet '{sheet}'...")
    return xl.parse(sheet)


def _lawa_cssclass_to_icon(css_class: str) -> str:
    """Map LAWA mapservice CssClass (e.g. 'risk-high-weekly') to our icon key."""
    c = css_class.lower()
    if "risk-low" in c:
        return "green"
    if "risk-medium" in c or "risk-caution" in c:
        return "amber"
    if "risk-high" in c:
        return "red"
    return "unknown"


def _lawa_icon_to_description(icon: str) -> str:
    mapping = {"green": "Suitable for swimming", "amber": "Caution advised", "red": "Unsuitable for swimming"}
    return mapping.get(icon, "")


def fetch_lawa_live_status() -> dict | None:
    """
    Fetch current swim status from LAWA live API (mapservice/swimsites) and
    scrape the latest sample date from the swimsite page HTML.
    Returns a dict with keys: icon, description, date (YYYY-MM-DD), css_class.
    Returns None if either request fails.
    """
    browser_headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "Referer": "https://www.lawa.org.nz/",
        "Accept": "application/json",
    }
    try:
        log.info("Fetching LAWA live swim status...")
        resp = SESSION.get(LAWA_SWIMSITES_URL, headers=browser_headers, timeout=30)
        resp.raise_for_status()
        sites = resp.json()
        site = next(
            (s for s in sites if s.get("Code", "").upper() == LAWA_LIVE_SITE_CODE),
            None,
        )
        if not site:
            log.warning(f"  Site {LAWA_LIVE_SITE_CODE} not found in swimsites response.")
            return None
        css_class = site.get("CssClass", "")
        icon = _lawa_cssclass_to_icon(css_class)
        log.info(f"  Live CssClass: {css_class} -> icon: {icon}")
    except Exception as e:
        log.warning(f"  Could not fetch live swim status: {e}")
        return None

    # Scrape sample date from swimsite HTML (server-rendered)
    sample_date = None
    try:
        page_resp = SESSION.get(
            LAWA_BASE_URL + LAWA_SWIMSITE_PAGE,
            headers={**browser_headers, "Accept": "text/html"},
            timeout=20,
        )
        page_resp.raise_for_status()
        m = re.search(r"Last sampled (\d{1,2} \w+ \d{4})", page_resp.text)
        if m:
            raw = m.group(1)
            sample_date = datetime.datetime.strptime(raw, "%d %b %Y").strftime("%Y-%m-%d")
            log.info(f"  Scraped sample date: {raw} -> {sample_date}")
    except Exception as e:
        log.warning(f"  Could not scrape sample date from LAWA page: {e}")

    return {
        "icon":        icon,
        "description": _lawa_icon_to_description(icon),
        "date":        sample_date,
        "css_class":   css_class,
    }


def _apply_live_status(ecoli_data: dict, live: dict) -> None:
    """
    If the live LAWA status is more recent than the latest Excel reading,
    replace the 'latest' entry with the live status (value will be null
    because numeric readings aren't available from the live API).
    Mutates ecoli_data in place.
    """
    if not live or not live.get("date"):
        return
    live_dt = datetime.datetime.strptime(live["date"], "%Y-%m-%d")
    try:
        excel_dt = datetime.datetime.strptime(ecoli_data["latest"]["date"], "%Y-%m-%d")
    except (KeyError, ValueError):
        excel_dt = datetime.datetime.min

    if live_dt > excel_dt:
        log.info(
            f"  Live date {live['date']} is newer than Excel date "
            f"{ecoli_data['latest']['date']} — updating latest status."
        )
        ecoli_data["latest"] = {
            "date":        live["date"],
            "value":       None,
            "icon":        live["icon"],
            "description": live["description"],
        }
    elif live_dt == excel_dt and live["icon"] != ecoli_data["latest"].get("icon"):
        log.info(
            f"  Same date but different icon: live={live['icon']}, "
            f"excel={ecoli_data['latest'].get('icon')} — using live."
        )
        ecoli_data["latest"]["icon"]        = live["icon"]
        ecoli_data["latest"]["description"] = live["description"]
    else:
        log.info(
            f"  Excel data ({ecoli_data['latest']['date']}) is as recent as "
            f"live ({live['date']}) — no override needed."
        )


def extract_swim_data(df: pd.DataFrame) -> dict:
    """Extract E.coli and Cyanobacteria data for LAWA_SITE_ID."""
    site_df = df[df["LawaSiteID"].str.lower() == LAWA_SITE_ID].copy()
    if site_df.empty:
        raise RuntimeError(f"No rows found for site {LAWA_SITE_ID} in LAWA data.")
    site_df["DateCollected"] = pd.to_datetime(site_df["DateCollected"])
    site_df = site_df.sort_values("DateCollected", ascending=False)

    result = {}
    for indicator, key in [("E.coli", "ecoli"), ("Cyanobacteria", "cyanobacteria")]:
        ind_df = site_df[site_df["Indicator"] == indicator].reset_index(drop=True)
        if ind_df.empty:
            log.warning(f"No {indicator} data found for {LAWA_SITE_ID}")
            result[key] = None
            continue

        latest = ind_df.iloc[0]
        history = ind_df.head(HISTORY_ROWS)

        result[key] = {
            "latest": {
                "date":        latest["DateCollected"].strftime("%Y-%m-%d"),
                "value":       _safe_num(latest["Value"]),
                "icon":        str(latest.get("SwimIcon", "")).strip().lower(),
                "description": str(latest.get("SwimmingGuidelinesTestResultDescription", "")).strip(),
            },
            "history": [
                {
                    "date":  row["DateCollected"].strftime("%Y-%m-%d"),
                    "value": _safe_num(row["Value"]),
                    "icon":  str(row.get("SwimIcon", "")).strip().lower(),
                }
                for _, row in history.iterrows()
            ],
        }
        log.info(
            f"  {indicator}: latest {latest['DateCollected'].date()} "
            f"= {latest['Value']} ({latest.get('SwimIcon', '?')})"
        )

    # Supplement with live LAWA status (current season data not in Excel)
    live = fetch_lawa_live_status()
    if live and result.get("ecoli"):
        _apply_live_status(result["ecoli"], live)

    result["lastUpdated"] = datetime.datetime.now().strftime("%Y-%m-%dT%H:%M:%S")
    return result


def _safe_num(v):
    try:
        f = float(v)
        return int(f) if f == int(f) else round(f, 1)
    except (TypeError, ValueError):
        return None


# ── Hilltop helpers ───────────────────────────────────────────────────────────

def _hilltop_latest(site: str, measurement: str) -> dict | None:
    """
    Fetch the most recent value via the Horizons EnviroData Hilltop proxy.
    EnviroData uses ISO 8601 timeInterval (e.g. 'P7D/now') instead of From/To.
    Response XML uses <E><T>timestamp</T><I1>value</I1></E> elements.
    Stage values are in mm; Flow values are in L/s.
    """
    params = {
        "service":      "Hilltop",
        "request":      "GetData",
        "site":         site,
        "measurement":  measurement,
        "timeInterval": "P7D/now",
        "interval":     "raw",
    }
    try:
        resp = SESSION.get(HILLTOP_URL, params=params, timeout=30)
        resp.raise_for_status()
        root = ET.fromstring(resp.content)
        values = root.findall(".//E")
        if not values:
            log.warning(f"  No data: {site} / {measurement}")
            return None
        latest = values[-1]
        raw_val = latest.findtext("I1") or latest.findtext("I2")
        if raw_val is None:
            log.warning(f"  No value element in response: {site} / {measurement}")
            return None
        return {
            "value":     float(raw_val),
            "timestamp": latest.findtext("T") or "",
        }
    except ET.ParseError as e:
        log.error(f"  XML parse error ({site} / {measurement}): {e}")
        return None
    except Exception as e:
        log.error(f"  Hilltop error ({site} / {measurement}): {e}")
        return None


def extract_river_data() -> dict:
    """Fetch Stage and Flow for Tōtara Reserve and Piripiri via EnviroData proxy."""
    log.info("Fetching river data via EnviroData Hilltop proxy...")
    tr_stage = _hilltop_latest(TOTARA_SITE,   STAGE_MEAS)
    # Totara Reserve has no flow rating curve — skip flow fetch
    pp_stage = _hilltop_latest(PIRIPIRI_SITE, STAGE_MEAS)
    pp_flow  = _hilltop_latest(PIRIPIRI_SITE, FLOW_MEAS)

    def _stage_m(r):
        return round(r["value"] / 1000, 3) if r else None

    def _flow_m3s(r):
        return round(r["value"] / 1000, 3) if r else None

    def _site_block(stage_r, flow_r):
        return {
            "stage":     _stage_m(stage_r),
            "stageTime": stage_r["timestamp"] if stage_r else None,
            "flow":      _flow_m3s(flow_r),
            "flowTime":  flow_r["timestamp"]  if flow_r  else None,
        }

    river = {
        "totaraReserve": _site_block(tr_stage, None),
        "piripiri":      _site_block(pp_stage, pp_flow),
        "lastUpdated":   datetime.datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ"),
    }

    for label, stage_r, flow_r in [
        ("Totara Reserve", tr_stage, None),
        ("Piripiri",       pp_stage, pp_flow),
    ]:
        sv = f"{_stage_m(stage_r)} m" if stage_r else "n/a"
        fv = f"{_flow_m3s(flow_r)} m3/s" if flow_r else "n/a"
        log.info(f"  {label}: stage={sv}  flow={fv}")

    return river


# ── PCO helpers ───────────────────────────────────────────────────────────────

def date_to_fy(dt) -> str | None:
    """Convert a datetime to a financial-year label, e.g. 2024-10-01 → '24-25'."""
    try:
        if pd.isna(dt):
            return None
    except (TypeError, ValueError):
        return None
    month, year = dt.month, dt.year
    if month >= 7:
        return f"{str(year)[2:]}-{str(year + 1)[2:]}"
    return f"{str(year - 1)[2:]}-{str(year)[2:]}"


def _fetch_agol_df(gis, service_url: str, layer_id: int, where: str = "1=1") -> pd.DataFrame:
    """Query an ArcGIS FeatureServer layer/table via the SDK, return as DataFrame."""
    from arcgis.features import FeatureLayer
    url   = f"{service_url.rstrip('/')}/{layer_id}"
    layer = FeatureLayer(url, gis=gis)
    name  = getattr(layer.properties, "name", url.split("/")[-1])
    log.info(f"  Querying {name} (layer {layer_id}) where: {where[:80]}...")
    fset  = layer.query(where=where, out_fields="*", return_geometry=False)
    df    = fset.sdf
    log.info(f"    → {len(df):,} records")
    return df


def _fetch_reserve_boundary(gis):
    """
    Fetch the Tōtara Reserve polygon from the HRC Icon Sites layer.

    Kept in the layer's own spatial reference, so the intersect against the pest
    layers does not depend on a reprojection. Returns None if the site is missing.
    """
    from arcgis.features import FeatureLayer
    log.info("  Fetching Tōtara Reserve boundary from HRC Icon Sites layer...")
    layer = FeatureLayer(f"{ICON_SITES_URL}/{ICON_SITES_LAYER_ID}", gis=gis)
    fset  = layer.query(
        where=f"SiteName = '{TOTARA_SITE_NAME}'",
        out_fields="SiteName",
        return_geometry=True,
    )
    if not fset.features:
        log.warning(f"  '{TOTARA_SITE_NAME}' not found in Icon Sites layer")
        return None
    geom = fset.features[0].geometry
    log.info(f"  Reserve boundary fetched (wkid "
             f"{geom.get('spatialReference', {}).get('wkid', '?')})")
    return geom


def _fetch_in_reserve(gis, service_url: str, layer_id: int, reserve_geom,
                      buffer_m: float = 0, where: str = "1=1") -> pd.DataFrame:
    """
    Query a FeatureServer layer for every feature intersecting the reserve polygon,
    or within buffer_m metres of it, optionally narrowed by an attribute filter.

    Sent as a POST: the polygon is ~1,400 vertices (~42 KB of JSON), too long for
    the GET URL FeatureLayer.query() builds, which AGOL rejects with 502s.
    Pages through results in case the layer's maxRecordCount is exceeded.
    """
    from arcgis.features import FeatureLayer
    url   = f"{service_url.rstrip('/')}/{layer_id}"
    layer = FeatureLayer(url, gis=gis)
    name  = getattr(layer.properties, "name", url.split("/")[-1])
    sr    = reserve_geom.get("spatialReference", {}).get("wkid")
    log.info(f"  Querying {name} (layer {layer_id}) intersecting the reserve"
             f"{f' + {buffer_m:g} m' if buffer_m else ''}...")

    params = {
        "f":              "json",
        "where":          where,
        "geometry":       json.dumps(reserve_geom),
        "geometryType":   "esriGeometryPolygon",
        "inSR":           sr,
        "spatialRel":     "esriSpatialRelIntersects",
        "outFields":      "*",
        "returnGeometry": "false",
    }
    if buffer_m:
        params.update({"distance": buffer_m, "units": "esriSRUnit_Meter"})

    rows, offset = [], 0
    while True:
        resp = gis._con.post(f"{url}/query", {**params, "resultOffset": offset})
        if "error" in resp:
            raise RuntimeError(f"{name} query error: {resp['error']}")
        feats = resp.get("features", [])
        rows.extend(f["attributes"] for f in feats)
        if not resp.get("exceededTransferLimit") or not feats:
            break
        offset += len(feats)

    df = pd.DataFrame(rows)
    log.info(f"    → {len(df):,} features in reserve")
    if "GlobalID" in df.columns:
        log.debug(f"    {name} GlobalIDs in reserve: "
                  f"{sorted(df['GlobalID'].dropna().astype(str).tolist())}")
    return df


def _find_parent_col(df: pd.DataFrame) -> str | None:
    """Find the column in a related table that holds the parent feature's GlobalID."""
    for cand in ("TrapParentID", "ParentGlobalID", "ParentID"):
        if cand in df.columns:
            return cand
    pid_cols = [c for c in df.columns if "parent" in c.lower()]
    return pid_cols[0] if pid_cols else None


def _norm_ids(series: pd.Series) -> pd.Series:
    """Normalise GlobalIDs for joining: no braces, lower case."""
    return series.dropna().astype(str).str.strip("{}").str.lower()


# ── PCO data extraction ────────────────────────────────────────────────────────

def extract_pco_data() -> dict | None:
    """
    Fetch predator control data for Tōtara Reserve from AGOL.

    Selection is a live spatial intersect against the Tōtara Reserve polygon
    (HRC Icon Sites, SiteName = 'Totara Reserve'), repeated every run so traps
    and stations added or removed later are picked up.

    Traps + catches: Animal Pest Control layer (layer 0) + inspection table (1).
      Every trap in the reserve or within TRAP_BUFFER_M of it, whoever the PCO. TrapType containing "Vespex"
      → wasp bait stations; everything else → animal traps.

    Possum bait stations: PC_Possum_Control_Layer_2025 (layer 0) + fills (2).
      PCO 'Totara' stations not in Error/Removed status, within BAIT_BUFFER_M of the reserve.

    Requires ArcGIS Pro Python environment (arcgis SDK) for authenticated
    AGOL access. Returns None on failure, or when either intersect comes back
    empty, so the page keeps its last good data rather than showing zeros.
    """
    log.info("Processing PCO / Predator Control data...")

    if not TRAP_SERVICE_URL:
        log.warning("  TRAP_SERVICE_URL not set — skipping PCO data.")
        return None

    try:
        from arcgis.gis import GIS
        gis = GIS("pro")
        log.info(f"  Connected to AGOL as: {gis.properties.user.username}")
    except Exception:
        log.exception("  Cannot connect to AGOL — PCO data skipped")
        return None

    try:
        reserve_geom = _fetch_reserve_boundary(gis)
    except Exception:
        log.exception("  Reserve boundary query failed — PCO data skipped")
        return None
    if reserve_geom is None:
        return None

    bio_totara = {"total": 0, "byType": {"labels": [], "data": []}}
    vespex     = {"total": 0, "byType": {"labels": [], "data": []}}
    catches_by_fy: dict = {"labels": [], "species": [], "data": {}}
    trap_checks_by_fy: dict = {"labels": [], "data": []}

    # ── Trap inventory + catch records ────────────────────────────────────────
    try:
        traps = _fetch_in_reserve(gis, TRAP_SERVICE_URL, TRAP_LAYER_ID, reserve_geom,
                                  buffer_m=TRAP_BUFFER_M)
    except Exception:
        log.exception("  Trap intersect query failed — PCO data skipped")
        return None
    if traps.empty:
        log.warning("  No traps found in the reserve — treating as a failed query, "
                    "not zero. predator-control.html left as it was.")
        return None

    try:
        log.info(f"  Trap columns: {sorted(traps.columns.tolist())}")
        if "PCOName" in traps.columns:
            log.info(f"  PCOName counts: {dict(traps['PCOName'].value_counts(dropna=False))}")

        if "TrapType" in traps.columns:
            traps["TrapType"] = traps["TrapType"].str.strip()
            log.info(f"  TrapType counts: {dict(traps['TrapType'].value_counts(dropna=False))}")
            is_wasp = traps["TrapType"].astype(str).str.contains("vespex", case=False)
        else:
            log.warning("  No TrapType column — cannot split Vespex from traps")
            is_wasp = pd.Series(False, index=traps.index)
        bio_df  = traps[~is_wasp]
        wasp_df = traps[is_wasp]

        for out, df in ((bio_totara, bio_df), (vespex, wasp_df)):
            out["total"] = int(len(df))
            if "TrapType" in df.columns and not df.empty:
                tc = df["TrapType"].value_counts()
                out["byType"] = {
                    "labels": list(tc.index),
                    "data":   [int(v) for v in tc.values],
                }

        log.info(f"  Animal traps: {bio_totara['total']}, "
                 f"Vespex stations: {vespex['total']}")
        log.info(f"  Animal trap types: {bio_totara['byType']}")
        log.info(f"  Vespex types: {vespex['byType']}")

        # Catch records — pull full inspection table and filter by trap GlobalID
        trap_ids = (set(_norm_ids(traps["GlobalID"]))
                    if "GlobalID" in traps.columns else set())

        try:
            insp_all = _fetch_agol_df(gis, TRAP_SERVICE_URL, INSP_TABLE_ID,
                                      where="1=1")
        except Exception:
            log.exception("  Inspection table query failed")
            insp_all = pd.DataFrame()

        if not insp_all.empty:
            log.info(f"  Inspection columns: {sorted(insp_all.columns.tolist())}")

            join_col = _find_parent_col(insp_all)
            log.info(f"  Inspection join column: {join_col}")

            if join_col and trap_ids:
                norm = insp_all[join_col].astype(str).str.strip("{}").str.lower()
                insp = insp_all[norm.isin(trap_ids)].copy()
            else:
                insp = pd.DataFrame()
            log.info(f"  Inspection records for reserve traps: {len(insp):,}")

            if not insp.empty and "created_date" in insp.columns \
                    and "SpeciesCaught" in insp.columns:
                insp["_dt"] = pd.to_datetime(insp["created_date"],
                                             unit="ms", errors="coerce")
                insp["_fy"] = insp["_dt"].apply(date_to_fy)

                # Trap checks: every inspection bar the one logging the trap's install
                if "TrapStatus2" in insp.columns:
                    is_install = insp["TrapStatus2"].astype(str).str.strip().str.lower() == "initial set"
                    checks = insp[~is_install]
                else:
                    checks = insp
                cc = checks["_fy"].dropna().value_counts()
                cc_fys = sorted(cc.index, key=lambda s: s.split("-")[0])
                trap_checks_by_fy = {"labels": cc_fys, "data": [int(cc[f]) for f in cc_fys]}
                log.info(f"  Trap checks by FY: {list(zip(cc_fys, trap_checks_by_fy['data']))}")

                # Log every species present so the user can verify what's captured
                all_sp = insp["SpeciesCaught"].dropna().value_counts()
                log.info(f"  All species in inspection records: {dict(all_sp)}")

                # Filter to actual catches
                exclude = {"", "nothing caught", "nil", "none", "no catch"}
                caught = insp[
                    insp["SpeciesCaught"].notna() &
                    ~insp["SpeciesCaught"].str.strip().str.lower().isin(exclude)
                ].copy()
                log.info(f"  Records with a catch: {len(caught):,}")

                if not caught.empty:
                    # Use CATCH_SPECIES list where species are present; fall back
                    # to top-8 by count for anything not in the list.
                    present = [s for s in CATCH_SPECIES
                               if s in caught["SpeciesCaught"].values]
                    extra   = [s for s in caught["SpeciesCaught"].unique()
                               if s not in CATCH_SPECIES]
                    if extra:
                        log.info(f"  Species outside CATCH_SPECIES list: {extra}")
                    display_sp = present if present else list(
                        caught["SpeciesCaught"].value_counts().head(8).index
                    )

                    pivot = (
                        caught[caught["SpeciesCaught"].isin(display_sp)]
                        .groupby(["_fy", "SpeciesCaught"])
                        .size()
                        .unstack(fill_value=0)
                    )
                    fy_order = sorted(
                        [fy for fy in pivot.index if fy],
                        key=lambda s: s.split("-")[0]
                    )
                    pivot = pivot.reindex(fy_order)

                    catches_by_fy = {
                        "labels":  fy_order,
                        "species": display_sp,
                        "data": {
                            sp: [
                                int(pivot.at[fy, sp])
                                if sp in pivot.columns else 0
                                for fy in fy_order
                            ]
                            for sp in display_sp
                        },
                    }
                    log.info(f"  Catches by FY: "
                             f"{list(zip(fy_order, [sum(catches_by_fy['data'][s][i] for s in display_sp) for i in range(len(fy_order))]))}")

    except Exception:
        log.exception("  Trap/inspection processing failed")

    # ── Possum bait stations ──────────────────────────────────────────────────
    possum_bait: dict = {
        "withinReserve": None,
        "fills":         {"labels": [], "fillCounts": {}},
    }
    try:
        stations = _fetch_in_reserve(gis, POSSUM_SERVICE_URL, POSSUM_BAIT_LAYER_ID,
                                     reserve_geom, buffer_m=BAIT_BUFFER_M,
                                     where=BAIT_WHERE)
    except Exception:
        log.exception("  Possum bait station intersect query failed — PCO data skipped")
        return None
    if stations.empty:
        log.warning("  No possum bait stations found in the reserve — treating as a "
                    "failed query, not zero. predator-control.html left as it was.")
        return None

    possum_bait["withinReserve"] = int(len(stations))
    log.info(f"  Possum bait stations in reserve: {possum_bait['withinReserve']}")
    log.info(f"  Possum station columns: {sorted(stations.columns.tolist())}")

    try:
        station_ids = (set(_norm_ids(stations["GlobalID"]))
                       if "GlobalID" in stations.columns else set())

        possum_insp = _fetch_agol_df(
            gis, POSSUM_SERVICE_URL, POSSUM_INSP_LAYER_ID, where="1=1"
        )
        log.info(f"  Possum inspection columns: {sorted(possum_insp.columns.tolist())}")

        if not possum_insp.empty and station_ids:
            join_col = _find_parent_col(possum_insp)
            log.info(f"  Possum inspection join column: {join_col}")

            if join_col:
                norm   = possum_insp[join_col].astype(str).str.strip("{}").str.lower()
                insp_f = possum_insp[norm.isin(station_ids)].copy()
                log.info(f"  Possum inspection records matched: {len(insp_f):,}")

                # Each inspection record is one fill visit; split by toxin
                date_col = "created_date"
                fill_col = "Toxin"
                if fill_col in insp_f.columns:
                    log.info(f"  Toxin counts: {dict(insp_f[fill_col].value_counts(dropna=False))}")
                    insp_f[fill_col] = insp_f[fill_col].fillna("Not recorded")

                if date_col in insp_f.columns and fill_col in insp_f.columns                         and not insp_f.empty:
                    insp_f["_dt"] = pd.to_datetime(
                        insp_f[date_col], unit="ms", errors="coerce"
                    )
                    insp_f["_fy"] = insp_f["_dt"].apply(date_to_fy)
                    fill_grp = (
                        insp_f.groupby(["_fy", fill_col])
                        .size()
                        .unstack(fill_value=0)
                    )
                    fy_order = sorted(
                        [fy for fy in fill_grp.index if fy],
                        key=lambda s: s.split("-")[0],
                    )
                    fill_grp  = fill_grp.reindex(fy_order)
                    fill_keys = sorted(fill_grp.columns.tolist(), key=str)
                    possum_bait["fills"] = {
                        "labels": fy_order,
                        "fillCounts": {
                            str(k): [
                                int(fill_grp.at[fy, k])
                                if k in fill_grp.columns else 0
                                for fy in fy_order
                            ]
                            for k in fill_keys
                        },
                    }
                    log.info(f"  Possum fills: {fy_order}, keys: {fill_keys}")

                    # Bait take: what was left in the station at each fill visit
                    # (All / Half / None). Half or None means possums took bait.
                    if "BaitRemaining" in insp_f.columns:
                        br = insp_f["BaitRemaining"].astype(str).str.strip().str.lower()
                        possum_bait["baitRemaining"] = {
                            "labels": fy_order,
                            **{
                                key: [int(((insp_f["_fy"] == fy) & (br == key)).sum())
                                      for fy in fy_order]
                                for key in ("all", "half", "none")
                            },
                        }
                        log.info(f"  Bait remaining by FY: {possum_bait['baitRemaining']}")

                    undated = int(insp_f["_dt"].isna().sum())
                    if undated:
                        log.info(f"  {undated:,} possum inspections have no created_date "
                                 f"and are left out of the per-FY figures")

    except Exception:
        log.exception("  Possum inspection query failed")

    return {
        "generated":   datetime.datetime.now().isoformat(),
        "bioTotara":   bio_totara,
        "vespex":      vespex,
        "catchesByFy": catches_by_fy,
        "trapChecksByFy": trap_checks_by_fy,
        "possumBait":  possum_bait,
        "rtci":        extract_possum_rtci(),
        # one list for both monitoring charts; each page chart keeps the stretch
        # it draws (rodents from 2020, possums from the year before the first reading)
        "operations":  _pest_operations(PCO_OPS_FROM_YEAR),
    }


# ── RTCI (possum Residual Trap Catch Index) ───────────────────────────────────

# The index the team work to: a converted wax tag result, reported as a
# percentage, and the operation is judged against staying under this.
RTCI_TARGET = 2.0

# Baiting operations on the pest animal page start from 1 July of this year. The
# rodent tracking chart draws from 2020 (TTI_CHART_FROM in predator-control.html).
PCO_OPS_FROM_YEAR = 2019


def extract_possum_rtci() -> dict | None:
    """Possum abundance monitoring.

    Column C of the baiting sheet, stored as a fraction. Readings are sparse —
    monitoring happens around an operation, not on a schedule — so this is a
    short series of dated results rather than a continuous trend. The operations
    themselves are a separate list in the page data, shared with the rodent chart.
    """
    if not PEST_OPS_XLSX:
        log.info("  Baiting workbook not set in config.py — no possum RTCI")
        return None
    path = Path(PEST_OPS_XLSX)
    if not path.exists():
        log.info(f"  Baiting workbook not found, no possum RTCI: {path.name}")
        return None
    try:
        df = pd.read_excel(path, sheet_name=PEST_OPS_SHEET, header=None,
                           usecols=[0, 2], names=["Date", "RTCI"])
        df["Date"] = pd.to_datetime(df["Date"], errors="coerce")
        df["RTCI"] = pd.to_numeric(df["RTCI"], errors="coerce")
        df = df.dropna(subset=["Date", "RTCI"]).sort_values("Date")
        if df.empty:
            log.warning("  No possum RTCI readings found in the baiting workbook")
            return None
        readings = [{"date": r.Date.strftime("%Y-%m-%d"),
                     "value": round(float(r.RTCI) * 100, 1)} for r in df.itertuples()]
        out = {
            "readings": readings,
            "target": RTCI_TARGET,
        }
        log.info(f"  Possum RTCI: {len(readings)} readings "
                 f"{readings[0]['date'][:7]} to {readings[-1]['date'][:7]}, "
                 f"latest {readings[-1]['value']}% against a {RTCI_TARGET}% target")
        return out
    except Exception:
        log.exception("  Possum RTCI could not be read")
        return None



# ── TTI (Rodent Tracking Tunnel Index) ────────────────────────────────────────

def _read_tti_summary(path: Path) -> pd.DataFrame:
    """Summary spreadsheet: Location, Date, Rat TTI, Mouse TTI (0–1 scale).

    Tōtara rows only, averaged across monitoring lines per date — pre-2020 has
    one row per line, later years a single 'ALL' row, never both on one date.
    """
    df = pd.read_excel(path, usecols=[0, 1, 2, 3])
    df.columns = ["Location", "Date", "Rat_TTI", "Mouse_TTI"]
    df["Date"] = pd.to_datetime(df["Date"], errors="coerce")
    df = df.dropna(subset=["Location", "Date"])
    totara = df[
        df["Location"].str.contains("Reserve", na=False) &
        ~df["Location"].str.contains("Kahikatea", na=False)
    ]
    return (
        totara.groupby("Date")
        .agg(rat=("Rat_TTI", "mean"), mouse=("Mouse_TTI", "mean"))
        .reset_index()
    )


def _read_tti_raw(path: Path) -> pd.DataFrame:
    """Raw tunnel records: one row per tunnel per survey, Rat/Mouse 1 = tracked.

    TTI per line is the share of its tunnels tracked; the survey figure is the
    mean across lines (the DOC method — equal to the plain share while every
    line has 10 tunnels, and still right if one loses a tunnel).
    """
    df = pd.read_excel(path)
    df["Date"] = pd.to_datetime(df["Date"], errors="coerce")
    df = df.dropna(subset=["Date", "Line"])
    for col in ("Rat", "Mouse"):
        df[col] = pd.to_numeric(df[col], errors="coerce")
    return (
        df.groupby(["Date", "Line"])[["Rat", "Mouse"]].mean()
        .groupby("Date").mean()
        .rename(columns={"Rat": "rat", "Mouse": "mouse"})
        .reset_index()
    )


def extract_tti_data() -> dict | None:
    """
    Rodent Tracking Tunnel Index, from two local spreadsheets:
      - config.TOTARA_TTI_RAW_XLSX — raw tunnel records, May 2022 on. TTI is
        calculated from these and wins for every date they cover.
      - config.TOTARA_TTI_XLSX — the older summary sheet, used for the surveys
        before the raw records start (Nov 2010 on).
    Either file alone is enough. Returns None if neither can be read.
    """
    raw_path = getattr(config, "TOTARA_TTI_RAW_XLSX", None) if config else None
    raw_path = Path(raw_path) if raw_path else None

    parts = []
    for label, path, reader in (("raw", raw_path, _read_tti_raw),
                                ("summary", TTI_EXCEL_PATH, _read_tti_summary)):
        if path is None:
            log.warning(f"  TTI {label} spreadsheet not set in config.py")
            continue
        if not path.exists():
            log.warning(f"  TTI {label} spreadsheet not found: {path}")
            continue
        try:
            parts.append((label, reader(path)))
        except PermissionError:
            log.warning(f"  TTI {label} spreadsheet is open in Excel — close it and rerun: {path.name}")
        except Exception:
            log.exception(f"  TTI {label} spreadsheet read failed: {path.name}")

    if not parts:
        return None

    try:
        found = dict(parts)
        if "raw" in found and "summary" in found:
            raw = found["raw"]
            older = found["summary"][found["summary"]["Date"] < raw["Date"].min()]
            grouped = pd.concat([older, raw], ignore_index=True)
            log.info(f"  TTI: {len(older)} summary surveys before "
                     f"{raw['Date'].min():%b %Y}, {len(raw)} calculated from raw records")
        else:
            grouped = next(iter(found.values()))
        grouped = grouped.sort_values("Date").reset_index(drop=True)

        if grouped.empty:
            log.warning("  No Totara Reserve TTI records found.")
            return None

        def _pct(v):
            try:
                return round(float(v) * 100, 1) if not pd.isna(v) else None
            except (TypeError, ValueError):
                return None

        latest = grouped.iloc[-1]
        result = {
            "latest": {
                "date":  latest["Date"].strftime("%Y-%m-%d"),
                "rat":   _pct(latest["rat"]),
                "mouse": _pct(latest["mouse"]),
            },
            "history": {
                "dates": [d.strftime("%Y-%m-%d") for d in grouped["Date"]],
                "rat":   [_pct(v) for v in grouped["rat"]],
                "mouse": [_pct(v) for v in grouped["mouse"]],
            },
        }
        log.info(f"  TTI latest ({latest['Date'].date()}): "
                 f"Rat={result['latest']['rat']}%  Mouse={result['latest']['mouse']}%")
        log.info(f"  TTI history: {len(grouped)} dates, "
                 f"{grouped['Date'].dt.year.min()}–{grouped['Date'].dt.year.max()}")
        return result

    except Exception:
        log.exception("  TTI processing failed")
        return None


# ── Pest plants ────────────────────────────────────────────────────────────────

def previous_financial_year(today=None) -> tuple[str, str]:
    """The FY most recently finished, as ('25-26', '2025-26').

    Copied from Icon_Sites_Data_Export.py rather than imported — importing that
    module sets up its own log file and exits when its config keys are missing.
    The page reports on a completed year: the current FY's records are not all
    in until it closes.
    """
    today = today or datetime.datetime.now()
    start = today.year - 1 if today.month >= 7 else today.year - 2
    return f"{str(start)[2:]}-{str(start + 1)[2:]}", f"{start}-{str(start + 1)[2:]}"


def latest_fy_with_records(df, fy_col: str, wanted: str, what: str = "records") -> str:
    """`wanted` if it has rows in `df`, else the newest FY that does.

    Copied from Icon_Sites_Data_Export.py. Contractor data arrives well after a
    year closes; publishing the empty year would zero every figure, so the page
    label follows the data and rolls forward on its own once the records land.
    """
    if fy_col not in df.columns or not df[df[fy_col] == wanted].empty:
        return wanted
    available = sorted(df[fy_col].dropna().unique())
    if not available:
        return wanted
    fallback = available[-1]
    log.warning(
        f"  No {what} for FY {wanted} yet -- showing FY {fallback} instead. "
        f"The page label rolls to {wanted} once its records land."
    )
    return fallback


def _rgba_to_hex(rgba) -> str | None:
    if not rgba or len(rgba) < 3:
        return None
    return "#{:02x}{:02x}{:02x}".format(*[int(c) for c in rgba[:3]])


def _fetch_pest_plant_symbology(gis) -> dict:
    """Species colours, size key and layer titles from the Tōtara web map.

    Layers are matched on their service URL, not their title, so renaming them in
    the map does not break this. Returns {} if the map cannot be read; the page
    then falls back to a neutral colour per species.
    """
    try:
        wm = gis.content.get(TOTARA_WEBMAP_ID).get_data() or {}
    except Exception:
        log.exception("  Could not read the Tōtara web map — species colours unavailable")
        return {}

    def walk(layers, parent=None):
        for lyr in layers or []:
            yield lyr, parent
            yield from walk(lyr.get("layers"), lyr)

    points = tracks = group = None
    for lyr, parent in walk(wm.get("operationalLayers")):
        url = str(lyr.get("url") or "")
        if "Contractor_Data/FeatureServer" not in url:
            continue
        if url.endswith(f"/{PEST_PLANT_POINTS_LAYER}"):
            points, group = lyr, parent
        elif url.endswith(f"/{PEST_PLANT_TRACKS_LAYER}"):
            tracks = lyr
    if points is None:
        log.warning("  Pest plant layer not found in the Tōtara web map — species colours unavailable")
        return {}

    renderer = ((points.get("layerDefinition") or {}).get("drawingInfo") or {}).get("renderer") or {}
    colours = {}
    for info in renderer.get("uniqueValueInfos") or []:
        hexcol = _rgba_to_hex((info.get("symbol") or {}).get("color"))
        if info.get("value") and hexcol:
            colours[str(info["value"])] = hexcol

    size = next((v for v in renderer.get("visualVariables") or []
                 if v.get("type") == "sizeInfo" and v.get("field")), {})

    # Tracks are a CIM line: the last solid stroke is the fill colour on top of
    # the casing beneath it.
    track_colour = None
    track_casing = None
    t_sym = (((tracks or {}).get("layerDefinition") or {}).get("drawingInfo") or {}) \
        .get("renderer", {}).get("symbol", {}).get("symbol", {})
    strokes = [s for s in t_sym.get("symbolLayers") or [] if s.get("type") == "CIMSolidStroke"]
    if strokes:
        track_colour = _rgba_to_hex(strokes[0].get("color"))
        if len(strokes) > 1:
            track_casing = _rgba_to_hex(strokes[-1].get("color"))

    log.info(f"  Web map symbology: {len(colours)} species colours, size by {size.get('field')}")
    return {
        "colours": colours,
        "sizeKey": {
            "field":    size.get("field"),
            "minValue": size.get("minDataValue"),
            "maxValue": size.get("maxDataValue"),
            "minSize":  size.get("minSize"),
            "maxSize":  size.get("maxSize"),
        } if size else None,
        "track": {"colour": track_colour, "casing": track_casing},
        "titles": {
            "group":  (group or {}).get("title"),
            "points": points.get("title"),
            "tracks": (tracks or {}).get("title"),
        },
    }


def _control_outcome(note) -> str:
    """Bucket the free-text Control_notes by its leading phrase."""
    text = note.strip().casefold()
    if text.startswith("controlled"):
        return "controlled"
    if text.startswith("partially"):
        return "partial"
    if text.startswith("not controlled"):
        return "notControlled"
    return "unrecorded"   # blank, 'Spotted', anything else


def extract_pest_plant_data() -> dict | None:
    """
    Pest plant control figures for the three pest-plant-*.html embeds.

    Waypoints: one row per weed location — SpeciesID, FinYr ('24-25'), Date
    (dd/mm/yyyy string), Size_sqm, Age_class (A/J/S), Control_notes (free text,
    bucketed by its leading phrase), RPMPspecies ('Y' or blank).
    Tracks: Distance_Km per GPS track walked.

    Reports the last completed FY, falling back to the newest FY with records.
    Returns None on failure or an empty layer, so the pages keep last good data.
    """
    log.info("Processing pest plant data...")

    try:
        from arcgis.gis import GIS
        gis = GIS("pro")
        log.info(f"  Connected to AGOL as: {gis.properties.user.username}")
    except Exception:
        log.exception("  Cannot connect to AGOL — pest plant data skipped")
        return None

    try:
        item = gis.content.get(PEST_PLANT_ITEM_ID)
        svc  = item.url
        wp = _fetch_agol_df(gis, svc, PEST_PLANT_POINTS_LAYER)
        pl = _fetch_agol_df(gis, svc, PEST_PLANT_TRACKS_LAYER)
    except Exception:
        log.exception("  Pest plant layer query failed — pest plant data skipped")
        return None

    if wp.empty:
        log.warning("  Pest plant waypoints came back empty — keeping the last good page data")
        return None

    symbology = _fetch_pest_plant_symbology(gis)
    colours   = {k.casefold(): v for k, v in (symbology.get("colours") or {}).items()}

    wp["SpeciesID"] = wp["SpeciesID"].fillna("Unrecorded").astype(str).str.strip()
    wp["_outcome"]  = wp["Control_notes"].fillna("").astype(str).map(_control_outcome)
    wp["_age"]      = wp["Age_class"].fillna("").astype(str).str.upper().str.strip()
    wp["_date"]     = pd.to_datetime(wp["Date"], dayfirst=True, errors="coerce")
    wp["_rpmp"]     = wp["RPMPspecies"].fillna("").astype(str).str.upper().isin(["Y", "YES"])
    wp["Size_sqm"]  = pd.to_numeric(wp["Size_sqm"], errors="coerce").fillna(0)
    km_col = "Distance_Km" if "Distance_Km" in pl.columns else None
    if km_col:
        pl[km_col] = pd.to_numeric(pl[km_col], errors="coerce").fillna(0)

    fys = sorted(wp["FinYr"].dropna().unique())

    def summarise(w: pd.DataFrame, p: pd.DataFrame) -> dict:
        outcome = w["_outcome"].value_counts()
        age     = w["_age"].value_counts()
        n       = int(len(w))
        controlled = int(outcome.get("controlled", 0))
        # % controlled is of records with an outcome noted — 22-23 left 206 notes
        # blank, which would otherwise read as a collapse in control.
        noted = n - int(outcome.get("unrecorded", 0))
        return {
            "records":       n,
            "species":       int(w["SpeciesID"].nunique()),
            "areaSqm":       int(round(float(w["Size_sqm"].sum()))),
            "km":            round(float(p[km_col].sum()), 1) if km_col and not p.empty else None,
            "tracks":        int(len(p)),
            "days":          int(w["_date"].dt.date.nunique()),
            "rpmp":          int(w["_rpmp"].sum()),
            "controlled":    controlled,
            "partial":       int(outcome.get("partial", 0)),
            "notControlled": int(outcome.get("notControlled", 0)),
            "unrecorded":    int(outcome.get("unrecorded", 0)),
            "controlledPct": round(controlled / noted * 100) if noted else None,
            "age":           {k: int(age.get(k, 0)) for k in ("A", "J", "S")},
        }

    by_fy = []
    for fy in fys:
        s = summarise(wp[wp["FinYr"] == fy], pl[pl["FinYr"] == fy] if "FinYr" in pl.columns else pl)
        s["fy"] = fy
        by_fy.append(s)

    wanted, _ = previous_financial_year()
    fy = latest_fy_with_records(wp, "FinYr", wanted, "pest plant records")
    current = next(s for s in by_fy if s["fy"] == fy)

    # One row per species, most records first. Counts and area per FY let the
    # page switch years without another run.
    species = []
    for name, grp in wp.groupby("SpeciesID"):
        colour = colours.get(name.casefold())
        if colour is None:
            log.warning(f"  '{name}' has no symbol in the web map — it does not draw on the map")
        species.append({
            "name":      name,
            "colour":    colour,
            "rpmp":      bool(grp["_rpmp"].any()),
            "total":     int(len(grp)),
            "areaSqm":   int(round(float(grp["Size_sqm"].sum()))),
            "byFy":      {f: int((grp["FinYr"] == f).sum()) for f in fys},
            "areaByFy":  {f: int(round(float(grp.loc[grp["FinYr"] == f, "Size_sqm"].sum()))) for f in fys},
        })
    species.sort(key=lambda s: -s["total"])

    log.info(
        f"  FY {fy}: {current['records']} records, {current['species']} species, "
        f"{current['areaSqm']:,} m², {current['km']} km, {current['controlledPct']}% controlled"
    )

    fy_start = 2000 + int(fy[:2])
    now = datetime.datetime.now()
    return {
        "generated": f"{now.day} {now:%b %Y}",
        "fy":        fy,
        "fyLabel":   f"{fy_start}-{fy[3:]}",
        "fyWanted":  wanted,
        "fys":       fys,
        "current":   current,
        "byFy":      by_fy,
        "allYears":  summarise(wp, pl),
        "species":   species,
        "sizeKey":   symbology.get("sizeKey"),
        "track":     symbology.get("track") or {"colour": None, "casing": None},
        "titles":    symbology.get("titles") or {},
    }


# ── Biodiversity — eBird, iNaturalist, bat monitoring ─────────────────────────
#
# Sightings are not dated on the page: eBird activity at Tōtara is sparse, so the
# page shows what has been recorded here rather than a recent window.
# Birds are merged across eBird and iNaturalist by iNaturalist taxon id (eBird
# scientific names are resolved to it), which sidesteps common-name spelling
# differences between the two. A bird's "records" are iNaturalist research-grade
# observations plus eBird checklists reporting it — a count of sightings, not of
# individual birds. Plants, insects and fungi are iNaturalist only.

def _inat(path: str, **params):
    time.sleep(1)  # iNaturalist asks for no more than about one request a second
    r = SESSION.get(f"{INAT_URL}/{path}", params=params, timeout=60)
    r.raise_for_status()
    return r.json()


def _ebird(path: str, **params):
    r = SESSION.get(f"{EBIRD_URL}/{path}", params=params, timeout=60,
                    headers={"X-eBirdApiToken": EBIRD_API_KEY})
    r.raise_for_status()
    return r.json()


def _inat_taxa(ids: list[int], locale: str) -> dict[int, dict]:
    """Full taxon records, 30 ids per call (the API's limit)."""
    out = {}
    for i in range(0, len(ids), 30):
        chunk = ",".join(map(str, ids[i:i + 30]))
        for t in _inat(f"taxa/{chunk}", locale=locale, preferred_place_id=INAT_NZ_PLACE)["results"]:
            out[t["id"]] = t
    return out


def _nz_status(ids: list[int]) -> dict[str, set]:
    """Which of these taxa iNaturalist lists as endemic / introduced / threatened in NZ."""
    out = {}
    for flag in ("endemic", "introduced", "threatened"):
        res = _inat("observations/species_counts", place_id=INAT_NZ_PLACE,
                    taxon_id=",".join(map(str, ids)), per_page=500, **{flag: "true"})["results"]
        out[flag] = {r["taxon"]["id"] for r in res}
    return out


IUCN_NAMES = {"CR": "Critically Endangered", "EN": "Endangered", "VU": "Vulnerable"}


def _nz_threat_status(taxon: dict) -> str | None:
    """A taxon's NZ Threat Classification status, else its global IUCN one.

    iNaturalist holds NZTCS statuses for some taxa only — swamp maire and
    ramarama carry just an IUCN Critically Endangered listing. IUCN Near
    Threatened and Least Concern are not shown as threatened."""
    for cs in taxon.get("conservation_statuses") or []:
        if (cs.get("place") or {}).get("id") == INAT_NZ_PLACE:
            return cs.get("status_name") or cs.get("status")
    for cs in taxon.get("conservation_statuses") or []:
        if not cs.get("place") and cs.get("authority") == "IUCN Red List" \
                and cs.get("status") in IUCN_NAMES:
            return f"{IUCN_NAMES[cs['status']]} (IUCN)"
    return None


def _split_names(en_name: str, mi_name: str | None) -> tuple[str | None, str]:
    """(te reo, English) from iNaturalist's NZ names.

    The NZ English name is sometimes 'Tauhou (Silvereye)' and sometimes plain
    'Fantail' with the te reo name only in the Māori locale, which may itself
    read 'Riroriro (Grey Warbler)'. A te reo-only name such as 'Kererū' stays as
    the main name with no English one."""
    m = re.fullmatch(r"(.+?)\s*\((.+)\)", en_name)
    if m:
        return m.group(1), m.group(2)
    if mi_name:
        mi = re.sub(r"\s*\(.*\)$", "", mi_name)
        if mi.lower() != en_name.lower():
            return mi, en_name
    return None, en_name


def _bird_data() -> dict:
    """Bird species across both eBird hotspots and iNaturalist, merged by taxon."""
    birds: dict = {}   # iNat taxon id (or eBird sci name if unresolved) → record

    # iNaturalist — research-grade bird observations in the reserve place
    res = _inat("observations/species_counts", place_id=INAT_PLACE_ID, iconic_taxa="Aves",
                quality_grade="research", per_page=500)["results"]
    inat_obs = 0
    for r in res:
        t = r["taxon"]
        birds[t["id"]] = {"id": t["id"], "sci": t["name"], "ebird": 0, "inat": r["count"]}
        inat_obs += r["count"]
    log.info(f"  iNaturalist birds: {len(res)} species, {inat_obs} research-grade observations")

    # eBird — every species on each hotspot's list, and how many checklists report it
    n_lists = 0
    if not EBIRD_API_KEY:
        log.warning("  EBIRD_API_KEY not set — eBird birds skipped.")
    else:
        codes, reported = set(), Counter()
        for loc, label in EBIRD_HOTSPOTS.items():
            loc_codes = _ebird(f"product/spplist/{loc}")
            lists = _ebird(f"product/lists/{loc}", maxResults=200)
            codes.update(loc_codes)
            n_lists += len(lists)
            for cl in lists:
                view = _ebird(f"product/checklist/view/{cl['subId']}")
                reported.update({o["speciesCode"] for o in view.get("obs", [])})
            log.info(f"  eBird {label}: {len(loc_codes)} species, {len(lists)} checklists")
        tax = _ebird("ref/taxonomy/ebird", species=",".join(sorted(codes)), fmt="json")
        for t in tax:
            if t.get("category") not in ("species", "issf", "form"):
                log.info(f"  eBird: skipping {t.get('comName')} ({t.get('category')})")
                continue
            sci = " ".join(t["sciName"].split()[:2])
            hits = _inat("taxa", q=sci, rank="species", is_active="true", per_page=5)["results"]
            exact = [h for h in hits if h["name"].lower() == sci.lower()]
            pick = (exact or hits or [None])[0]
            if pick is None:
                log.warning(f"  eBird {t['comName']} ({sci}) has no iNaturalist match — kept unclassified")
                key = sci
                birds.setdefault(key, {"id": None, "sci": sci, "en": t["comName"], "ebird": 0, "inat": 0})
            else:
                if not exact:
                    log.info(f"  eBird {sci} matched iNaturalist {pick['name']} (synonym)")
                key = pick["id"]
                birds.setdefault(key, {"id": key, "sci": pick["name"], "ebird": 0, "inat": 0})
            birds[key]["ebird"] += max(reported.get(t["speciesCode"], 0), 1)

    # Names and NZ status, from iNaturalist's NZ checklist
    ids = [b["id"] for b in birds.values() if b["id"]]
    en, mi = _inat_taxa(ids, "en"), _inat_taxa(ids, "mi")
    status = _nz_status(ids)
    out = []
    for b in birds.values():
        tid = b["id"]
        e = (en.get(tid) or {}).get("preferred_common_name") or b.get("en") or b["sci"]
        reo, eng = _split_names(e[0].upper() + e[1:], (mi.get(tid) or {}).get("preferred_common_name"))
        intro = tid in status["introduced"]
        out.append({
            "name": eng,
            # Te reo transliterations of introduced birds (Makipai, Tiu) are left off
            "mi": None if intro else reo,
            "sci": b["sci"],
            "status": ("unknown" if not tid else
                       "endemic" if tid in status["endemic"] else
                       "introduced" if intro else "native"),
            "threat": _nz_threat_status(en.get(tid) or {}) if tid in status["threatened"] else None,
            "ebird": b["ebird"],
            "inat": b["inat"],
        })
    out.sort(key=lambda s: (-(s["ebird"] + s["inat"]), s["name"]))
    log.info(f"  Birds combined: {len(out)} species — "
             + ", ".join(f"{k} {sum(s['status'] == k for s in out)}"
                         for k in ("endemic", "native", "introduced", "unknown")))
    for s in out:
        if s["threat"]:
            log.info(f"  Threatened bird: {s['name']} — {s['threat']}")
    photos = _inat_photos({"place_id": INAT_PLACE_ID, "iconic_taxa": "Aves",
                           "quality_grade": "research"}, 4)
    # Caption each photo with the list's own name for the species (te reo first)
    # rather than iNaturalist's subspecies name ('Mainland New Zealand Bellbird').
    by_sci = {s["sci"]: s for s in out}
    for p in photos:
        s = by_sci.get(" ".join((p["sci"] or "").split()[:2]))
        if s:
            p["name"] = s["mi"] or s["name"]
    log.info(f"  Bird photos: {[p['name'] for p in photos]}")
    return {"species": out, "ebirdChecklists": n_lists, "inatObs": inat_obs,
            "hotspots": list(EBIRD_HOTSPOTS.values()) if EBIRD_API_KEY else [],
            "photos": photos}


def _photo_credit(attribution: str) -> str:
    """'(c) Jane Doe, some rights reserved (CC BY-NC)' → 'Jane Doe'."""
    m = re.match(r"\(c\)\s*(.+?),", attribution or "")
    return m.group(1) if m else (attribution or "")


def _inat_photos(base: dict, n: int) -> list[dict]:
    """The latest photographed observations of endemic species, one per species.

    Only openly licensed photos, each carrying its photographer credit."""
    photos, seen = [], set()
    recent = _inat("observations", per_page=60, photos="true", photo_license=INAT_OPEN_LICENCES,
                   endemic="true", order_by="observed_on", locale="en",
                   preferred_place_id=INAT_NZ_PLACE, **base)
    for o in recent["results"]:
        t, ph = o.get("taxon") or {}, (o.get("photos") or [{}])[0]
        # One per species: a subspecies (North Island fantail) counts as its species.
        # ancestor_ids ends with the taxon itself, so its parent is the one before.
        anc = t.get("ancestor_ids") or []
        species_id = t.get("id") if t.get("rank") == "species" or len(anc) < 2 else anc[-2]
        if not ph.get("url") or not ph.get("license_code") or species_id in seen:
            continue
        seen.add(species_id)
        cn = t.get("preferred_common_name")
        # 'Kārearea (New Zealand Falcon)' → 'Kārearea', to fit the caption
        cn = re.sub(r"\s*\(.*\)$", "", cn) if cn else None
        photos.append({
            "url": ph["url"].replace("/square.", "/small."),
            "name": cn[0].upper() + cn[1:] if cn else t.get("name"),
            "sci": t.get("name"),
            "credit": _photo_credit(ph.get("attribution", "")),
            "licence": ph["license_code"].upper(),
            "obs": o.get("uri"),
        })
        if len(photos) == n:
            break
    return photos


def _inat_group(iconic: str, n_top: int, n_photos: int) -> dict:
    """Summary of one iconic group's research-grade observations in the reserve."""
    base = {"place_id": INAT_PLACE_ID, "iconic_taxa": iconic, "quality_grade": "research"}
    obs = _inat("observations", per_page=0, **base)["total_results"]
    sc = _inat("observations/species_counts", per_page=0, **base)
    # The "most recorded" list features native species only, so weeds such as
    # Krauss's spikemoss and tradescantia don't top the plants list.
    top = _inat("observations/species_counts", per_page=n_top, locale="en", native="true",
                preferred_place_id=INAT_NZ_PLACE, **base)["results"] if n_top else []
    flags = {f: _inat("observations/species_counts", per_page=0, **base, **{f: "true"})["total_results"]
             for f in ("native", "introduced", "endemic")}
    thr = _inat("observations/species_counts", per_page=50, threatened="true", **base)["results"]
    # iNaturalist's threatened flag can come from any authority (nīkau is flagged
    # while IUCN Least Concern); keep only taxa with a status worth showing.
    thr_taxa = _inat_taxa([r["taxon"]["id"] for r in thr], "en") if thr else {}
    threatened = []
    for tid, t in thr_taxa.items():
        st = _nz_threat_status(t)
        if st:
            threatened.append({"name": None, "sci": t["name"], "status": st, "taxon": t})
        else:
            log.info(f"  {t['name']} flagged threatened with no NZ or IUCN threat status — left off")

    def common(t):
        n = t.get("preferred_common_name")
        return n[0].upper() + n[1:] if n else t["name"]

    for s in threatened:
        s["name"] = common(s.pop("taxon"))

    photos = _inat_photos(base, n_photos)

    out = {
        "obs": obs,
        "species": sc["total_results"],
        **flags,
        "threatened": sorted(threatened, key=lambda s: s["name"]),
        "top": [{"name": common(r["taxon"]), "sci": r["taxon"]["name"], "count": r["count"]}
                for r in top],
        "photos": photos,
    }
    log.info(f"  iNaturalist {iconic}: {obs} obs, {out['species']} species "
             f"(native {flags['native']}, introduced {flags['introduced']}, endemic {flags['endemic']}, "
             f"threatened {len(threatened)}), {len(photos)} photos")
    return out


def extract_bat_data() -> dict | None:
    """One summary per bat detector export (one CSV per survey)."""
    if not BAT_CSV_GLOB:
        log.warning("  Bat exports not set in config.py (TOTARA_BAT_CSV_GLOB)")
        return None
    pattern = Path(BAT_CSV_GLOB)
    files = sorted(pattern.parent.glob(pattern.name))
    if not files:
        log.warning(f"  No bat exports match {pattern.name}")
        return None
    surveys = []
    for f in files:
        df = pd.read_csv(f)
        if df.empty:
            log.warning(f"  {f.name} is empty — skipped")
            continue
        df["night"] = pd.to_datetime(df["recording_night"], dayfirst=True)
        df["t"] = pd.to_datetime(df["captured_at"])
        det = df["species_detection"].fillna("")
        possible = det.str.startswith("Possible")
        bats = df[(det != "Non-bat") & (det != "") & ~possible]
        nights = pd.date_range(df["night"].min(), df["night"].max(), freq="D")
        per_night = bats.groupby("night").size().reindex(nights, fill_value=0)
        surveys.append({
            # the export's file name is deliberately not published: it would put
            # the name of a gitignored data file into this public repository
            "from": nights[0].strftime("%Y-%m-%d"),
            "to": nights[-1].strftime("%Y-%m-%d"),
            "nights": len(nights),
            "nightsWithBats": int((per_night > 0).sum()),
            "recorders": sorted(df["device_name"].dropna().unique().tolist()),
            "byRecorder": {k: int(v) for k, v in bats.groupby("device_name").size().items()},
            "triggers": len(df),
            "passes": len(bats),
            "possible": int(possible.sum()),
            "verified": int(bats["verification_status"].isin(["Verified", "Modified"]).sum()),
            "bySpecies": {k: int(v) for k, v in bats["species_detection"].value_counts().items()},
            "byHour": [int((bats["t"].dt.hour == h).sum()) for h in range(24)],
            "byNight": {"dates": [d.strftime("%Y-%m-%d") for d in nights],
                        "passes": [int(v) for v in per_night]},
        })
        log.info(f"  Bats {f.name}: {len(bats)} passes over {len(nights)} nights, "
                 f"{df['device_name'].nunique()} recorders")
    return {"surveys": surveys} if surveys else None


def _read_5mbc(path: Path, sheet, known_years: set | None = None) -> pd.DataFrame:
    """One sheet of count records, cleaned. Rows with no date are dropped — the
    count denominator is station × date — and the loss is logged, because a whole
    season arriving without dates would otherwise vanish without trace. It is only
    a warning where the year is not already covered by the master sheet."""
    df = pd.read_excel(path, sheet_name=sheet)
    df.columns = [str(c).replace("\n", " ").strip() for c in df.columns]
    df = df.dropna(subset=["Station number", "Species"])
    undated = df["Date"].isna().sum()
    if undated:
        years = sorted(set(pd.to_numeric(df.loc[df["Date"].isna(), "Year"],
                                         errors="coerce").dropna().astype(int)))
        covered = known_years is not None and years and set(years) <= known_years
        msg = (f"  5MBC {path.name} [{sheet}]: {undated} rows have no date and are "
               f"left out ({years or 'year unknown'})")
        log.info(msg + ", already in the master sheet") if covered else log.warning(msg)
    df = df.dropna(subset=["Date"])
    df["Date"] = pd.to_datetime(df["Date"])
    # the master stores Year as text and the newer workbooks as a float, and the
    # two cannot be grouped together until they agree
    df["Year"] = pd.to_numeric(df["Year"], errors="coerce").astype("Int64")
    df = df.dropna(subset=["Year"])
    df["Year"] = df["Year"].astype(int)
    df["station"] = df["Station number"].astype(str).str.strip().str.upper()
    df["transect"] = df["station"].str.extract(
        r"^(" + "|".join(sorted(FIVE_MBC_TRANSECTS, key=len, reverse=True)) + r")"
    )[0].map(FIVE_MBC_TRANSECTS)
    return df


def extract_5mbc_data(tti: dict | None = None) -> dict | None:
    """Five-minute bird counts: birds per count by year, native vs introduced,
    plus the per-species trends the Biodiversity team publish.

    A count is one station on one date. Figures are means per count, so years
    with more stations or repeat visits stay comparable. A year whose stations
    mostly differ from the year before starts a new series, and only the latest
    series is kept: the 2017–19 counts used different stations, observers and
    visits, and the reserve's annual report leaves them out for the same reason.
    """
    if not FIVE_MBC_XLSX:
        log.warning("  5MBC spreadsheet not set in config.py (TOTARA_5MBC_XLSX)")
        return None
    path = Path(FIVE_MBC_XLSX)
    if not path.exists():
        log.warning(f"  5MBC spreadsheet not found: {path.name}")
        return None
    df = _read_5mbc(path, FIVE_MBC_SHEET)

    # Seasons that have not been merged into the master sheet yet. A year the
    # master already holds is skipped, so merging one in later changes nothing.
    for extra in FIVE_MBC_EXTRA_XLSX:
        xpath = Path(extra)
        if not xpath.exists():
            log.info(f"  5MBC extra workbook not present, skipped: {xpath.name}")
            continue
        for sheet in pd.ExcelFile(xpath).sheet_names:
            try:
                part = _read_5mbc(xpath, sheet, known_years=set(df["Year"]))
            except KeyError:
                log.warning(f"  5MBC {xpath.name} [{sheet}]: unexpected columns, skipped")
                continue
            if part.empty:
                continue
            have = set(df["Year"])
            new = part[~part["Year"].isin(have)]
            skipped = sorted(set(part["Year"]) & have)
            if len(new):
                log.info(f"  5MBC {xpath.name} [{sheet}]: added "
                         f"{sorted(set(new['Year']))} ({len(new)} rows)")
                df = pd.concat([df, new], ignore_index=True)
            if skipped:
                log.info(f"  5MBC {xpath.name} [{sheet}]: {skipped} already in the "
                         f"master sheet, skipped")

    counts_raw = df.copy()     # before the species filter: the team group their
                               # native/introduced chart on the sheet's own Status
    # Every count, before any rows are dropped, so a count with nothing
    # identifiable in it still counts towards the means
    counts_all = df[["Year", "station", "Date"]].drop_duplicates()
    df = _5mbc_keys(df)

    years, series, prev_stations = [], 0, None
    for year, cy in counts_all.groupby("Year"):
        stations = set(cy["station"])
        if prev_stations is not None and len(stations & prev_stations) < len(stations) / 2:
            series += 1
        prev_stations = stations
        years.append({"year": int(year), "series": series,
                      **_5mbc_year(cy, df[df["Year"] == year])})
    if not years:
        log.warning("  5MBC spreadsheet has no counts")
        return None
    dropped = [y["year"] for y in years if y["series"] != series]
    if dropped:
        log.info(f"  5MBC: left out {dropped[0]}–{dropped[-1]}, counted at different stations")
    years = [y for y in years if y["series"] == series]

    latest = years[-1]["year"]
    dl = df[(df["Year"] == latest) & (df["status"] == "native")]
    per = dl.groupby("key")["Total"].sum() / years[-1]["counts"]
    top = [{"mi": FIVE_MBC_BIRDS[k][0], "name": FIVE_MBC_BIRDS[k][1] or FIVE_MBC_BIRDS[k][0],
            "perCount": round(float(v), 2), "watch": k in FIVE_MBC_WATCH}
           for k, v in per.sort_values(ascending=False).items() if v > 0]
    log.info(f"  5MBC: {len(years)} years {years[0]['year']}–{latest}, "
             f"{sum(y['counts'] for y in years)} counts; "
             f"{latest}: {years[-1]['native']} native birds per count")

    kept = [y["year"] for y in years]

    # Comparison sites: their own figures, worked the same way, for the same years
    control, control_raw, control_years = None, _read_5mbc_control(), []
    if control_raw is not None:
        outside = sorted(set(control_raw["Year"]) - set(kept))
        if outside:
            log.info(f"  5MBC control: {outside} not counted in the reserve, left out")
        control_raw = control_raw[control_raw["Year"].isin(kept)]
    if control_raw is not None and len(control_raw):
        control = _5mbc_keys(control_raw, "control ")
        counts_ctl = control_raw[["transect", "Year", "station", "Date"]].drop_duplicates()
        for (site, year), cy in counts_ctl.groupby(["transect", "Year"]):
            stats = _5mbc_year(cy, control[(control["transect"] == site)
                                           & (control["Year"] == year)])
            control_years.append({"site": site, "year": int(year), **stats})
            log.info(f"  5MBC control: {site} {year}, {stats['counts']} counts; "
                     f"{stats['native']} native birds per count")
    else:
        control_raw = None

    trend = _5mbc_trend(df, counts_raw[counts_raw["Year"].isin(kept)], kept, tti,
                        control, control_raw)
    return {"years": years, "top": top, "trend": trend, "control": control_years}


def _5mbc_keys(df: pd.DataFrame, label: str = "") -> pd.DataFrame:
    """Rows mapped to a FIVE_MBC_BIRDS key and its status, Total as a number.
    Names that are not a known bird are dropped, and named in a warning."""
    df = df.copy()
    raw = df["Species"].astype(str).str.strip().str.lower()
    df["key"] = raw.map(lambda n: FIVE_MBC_ALIASES.get(n, n))
    unknown = sorted(set(df["key"]) - set(FIVE_MBC_BIRDS) - FIVE_MBC_UNIDENTIFIED)
    if unknown:
        log.warning(f"  5MBC {label}names not in FIVE_MBC_BIRDS, left out: {unknown}")
    df = df[df["key"].isin(FIVE_MBC_BIRDS)].copy()
    df["status"] = df["key"].map(lambda k: FIVE_MBC_BIRDS[k][2])
    df["Total"] = pd.to_numeric(df["Total"], errors="coerce").fillna(0)
    return df


def _5mbc_year(cy: pd.DataFrame, dy: pd.DataFrame) -> dict:
    """One spring's figures. `cy` holds every count (station × date) that year,
    `dy` that year's rows after _5mbc_keys(). nativeSe is the standard error of
    native birds per count with the team's fixed divisor, the same error bar the
    trend charts carry."""
    n = len(cy)
    birds = dy.groupby("status")["Total"].sum()
    seen = dy[(dy["Total"] > 0) & (dy["status"] == "native")]
    native_sp = seen.groupby(["station", "Date"])["key"].nunique().sum() / n
    # a count with no native bird in it is a zero, not a missing value
    per_count = (dy[dy["status"] == "native"].groupby(["station", "Date"])["Total"].sum()
                 .reindex(pd.MultiIndex.from_frame(cy[["station", "Date"]]), fill_value=0))
    sd = per_count.std(ddof=1)
    return {
        "counts": n,
        "stations": cy["station"].nunique(),
        "from": cy["Date"].min().strftime("%Y-%m-%d"),
        "to": cy["Date"].max().strftime("%Y-%m-%d"),
        "native": round(float(birds.get("native", 0)) / n, 1),
        "introduced": round(float(birds.get("introduced", 0)) / n, 1),
        "nativeSpecies": round(float(native_sp), 1),
        "nativeSe": None if pd.isna(sd) else round(float(sd / np.sqrt(FIVE_MBC_SE_DIVISOR)), 2),
    }


def _read_5mbc_control() -> pd.DataFrame | None:
    """Comparison site counts, every sheet of every workbook in config. The site
    named in each row's Site column stands in for the transect, so the trend
    calculation treats each site as one more series. None when there are none."""
    parts = []
    for f in FIVE_MBC_CONTROL_XLSX:
        path = Path(f)
        if not path.exists():
            log.info(f"  5MBC control workbook not present, skipped: {path.name}")
            continue
        for sheet in pd.ExcelFile(path).sheet_names:
            try:
                part = _read_5mbc(path, sheet)
            except KeyError:
                log.warning(f"  5MBC control {path.name} [{sheet}]: unexpected columns, skipped")
                continue
            if "Site" not in part.columns:
                log.warning(f"  5MBC control {path.name} [{sheet}]: no Site column, skipped")
                continue
            part = part.dropna(subset=["Site"])
            part["transect"] = part["Site"].astype(str).str.strip()
            if len(part):
                parts.append(part)
    return pd.concat(parts, ignore_index=True) if parts else None


def _5mbc_series(sub: pd.DataFrame, years: list[int],
                 transects: list[str] | None = None) -> dict:
    """One chart's points: the mean of the rows at each transect each year.

    This is the Biodiversity team's calculation, reproduced rather than revised —
    a plain mean over the rows present, with no summing per station and no filling
    in of absent rows, and their fixed divisor for the standard error. Two
    consequences are theirs and are kept: a station carrying two spellings of one
    bird has the extra row averaged in, and a transect with no row for a species
    has no point rather than a zero.
    """
    by_t, se_t, n_t, points = [], [], [], []
    for name in transects or FIVE_MBC_TRANSECTS.values():
        means, ses, ns = [], [], []
        for y in years:
            vals = sub.loc[(sub["Year"] == y) & (sub["transect"] == name), "Total"]
            if not len(vals):
                means.append(None), ses.append(None), ns.append(0)
                continue
            means.append(round(float(vals.mean()), 3))
            sd = vals.std(ddof=1)
            ses.append(None if pd.isna(sd)
                       else round(float(sd / np.sqrt(FIVE_MBC_SE_DIVISOR)), 3))
            ns.append(int(len(vals)))
            points.append((y, float(vals.mean())))
        by_t.append(means), se_t.append(ses), n_t.append(ns)

    mean = []
    for j, _ in enumerate(years):
        vals = [row[j] for row in by_t if row[j] is not None]
        mean.append(round(float(np.mean(vals)), 3) if vals else None)
    return {"byTransect": by_t, "se": se_t, "rows": n_t, "mean": mean,
            "fit": _5mbc_fit(points)}


def _5mbc_fit(points: list[tuple[int, float]]) -> dict | None:
    """The fitted line and its 95% band, across every transect point — the same
    points the team's `geom_smooth(method = "lm")` uses. None where a line cannot
    be fitted, which is what an all-zero species gives."""
    if len(points) < 3:
        return None
    x = np.array([p[0] for p in points], float)
    y = np.array([p[1] for p in points], float)
    if np.allclose(y, y[0]):
        return None
    slope, intercept = np.polyfit(x, y, 1)
    resid = y - (slope * x + intercept)
    dof = len(x) - 2
    s2 = float(resid @ resid) / dof
    sxx = float(((x - x.mean()) ** 2).sum())
    if not sxx:
        return None
    tcrit = 2.12 if dof > 15 else 2.31 if dof > 8 else 2.78
    band = []
    for xi in np.linspace(x.min(), x.max(), 25):
        se = np.sqrt(s2 * (1 / len(x) + (xi - x.mean()) ** 2 / sxx))
        band.append([round(float(xi), 3),
                     round(float(slope * xi + intercept - tcrit * se), 3),
                     round(float(slope * xi + intercept + tcrit * se), 3)])
    return {"slope": round(float(slope), 4),
            "slopeSe": round(float(np.sqrt(s2 / sxx)), 4),
            "y0": round(float(slope * x.min() + intercept), 3),
            "y1": round(float(slope * x.max() + intercept), 3),
            "band": band}


def _5mbc_control_series(sub: pd.DataFrame, years: list[int], sites: list[str]) -> list:
    """A comparison site's points for one chart, worked exactly as a reserve
    transect's. Its own fitted line appears once it has three years of counts."""
    out = []
    for site in sites:
        s = _5mbc_series(sub, years, [site])
        out.append({"site": site, "mean": s["byTransect"][0], "se": s["se"][0],
                    "rows": s["rows"][0], "fit": s["fit"]})
    return out


def _5mbc_trend(df: pd.DataFrame, raw: pd.DataFrame, years: list[int],
                tti: dict | None, control: pd.DataFrame | None = None,
                control_raw: pd.DataFrame | None = None) -> dict:
    """Per-species and native/introduced trends, with the rat index for context.
    Comparison sites, if any, ride alongside under `control` on each chart."""
    unplaced = raw[raw["transect"].isna()]["station"].unique()
    if len(unplaced):
        log.warning(f"  5MBC: stations outside the known transects, left out of the "
                    f"trends: {sorted(unplaced)[:8]}")
    sites = sorted(control_raw["transect"].unique()) if control_raw is not None else []

    species = []
    for key in FIVE_MBC_TREND_SPECIES:
        mi, en, _ = FIVE_MBC_BIRDS[key]
        s = _5mbc_series(df[df["key"] == key], years)
        s.update(key=key, mi=mi, name=en if en != mi else None,
                 total=float(df.loc[df["key"] == key, "Total"].sum()))
        if sites:
            s["control"] = _5mbc_control_series(control[control["key"] == key], years, sites)
        species.append(s)
        if not s["total"]:
            log.info(f"  5MBC trend: {mi} has no records since {years[0]}, "
                     f"its chart is empty")

    # the native/introduced chart groups on the sheet's own Status column, over
    # every row, not just the species named in FIVE_MBC_BIRDS
    status = raw["Status"].astype(str).str.strip().str.lower()
    ctl_status = (control_raw["Status"].astype(str).str.strip().str.lower()
                  if sites else None)
    groups = []
    for value, label in (("native", "Native"), ("exotic", "Introduced")):
        s = _5mbc_series(raw[status == value], years)
        s.update(key=label, mi=label, name=None)
        if sites:
            s["control"] = _5mbc_control_series(control_raw[ctl_status == value], years, sites)
        groups.append(s)

    rat = {"dates": [], "rat": []}
    if tti and tti.get("history"):
        first = f"{years[0] - 1}-07-01"
        for d, v in zip(tti["history"]["dates"], tti["history"]["rat"]):
            if v is not None and d >= first:
                rat["dates"].append(d)
                rat["rat"].append(v)
    else:
        log.info("  5MBC trend: no TTI history, the rat index overlay is left off")

    return {"years": years,
            "transects": list(FIVE_MBC_TRANSECTS.values()),
            "controlSites": sites,
            "species": species, "groups": groups, "tti": rat,
            "events": _pest_operations(years[0] - 1)}


def _pest_operations(from_year: int) -> list[dict]:
    """Baiting operations and notable events, for the markers along the foot of
    the trend charts.

    Column A is the date and column B the treatment. The four header rows carry
    no date, so they drop out on their own. Hand maintained, so an absent or
    unreadable file is not an error: the charts simply carry no markers.
    """
    if not PEST_OPS_XLSX:
        log.info("  Baiting operations not set in config.py — no markers on the trends")
        return []
    path = Path(PEST_OPS_XLSX)
    if not path.exists():
        log.info(f"  Baiting operations file not found, no markers on the trends: {path.name}")
        return []
    try:
        df = pd.read_excel(path, sheet_name=PEST_OPS_SHEET, header=None,
                           usecols=[0, 1], names=["Date", "Treatment"])
        df = df.dropna(subset=["Treatment"])
        df["Date"] = pd.to_datetime(df["Date"], errors="coerce")
        df = df.dropna(subset=["Date"])
        df = df[df["Date"] >= pd.Timestamp(f"{from_year}-07-01")].sort_values("Date")
        out = []
        for r in df.itertuples():
            label = str(r.Treatment).strip()
            # the workbook shouts some labels; capitalise for display only, the
            # sheet itself is the team's and is left alone
            if label.isupper():
                label = label.title()
            kind = ("event" if any(w in label.lower() for w in PEST_EVENT_WORDS)
                    else "control")
            out.append({"date": r.Date.strftime("%Y-%m-%d"), "label": label, "kind": kind})

        for date, label in TOTARA_EXTRA_EVENTS:
            if date >= f"{from_year}-07-01":
                out.append({"date": date, "label": label, "kind": "event"})
        out.sort(key=lambda e: e["date"])

        kinds = Counter(e["kind"] for e in out)
        log.info(f"  Baiting operations on the trends: {kinds.get('control', 0)} operations, "
                 f"{kinds.get('event', 0)} events from {from_year} — "
                 f"{sorted({e['label'] for e in out})}")
        return out
    except Exception:
        log.exception("  Baiting operations could not be read — no markers on the trends")
        return []


def extract_biodiversity_data() -> dict | None:
    """Everything the biodiversity page shows. None keeps the page's last good data."""
    try:
        birds = _bird_data()
        plants  = _inat_group("Plantae", n_top=6, n_photos=4)
        insects = _inat_group("Insecta", n_top=6, n_photos=4)
        fungi   = _inat_group("Fungi",   n_top=0, n_photos=4)
    except Exception:
        log.exception("  Biodiversity fetch failed — page left as it was")
        return None
    # An empty answer from a feed is not the same as nothing being there.
    if not birds["species"] or not plants["species"]:
        log.warning("  Birds or plants came back empty — page left as it was")
        return None
    return {
        "generated": datetime.datetime.now().isoformat(),
        "birds": birds,
        "plants": plants,
        "insects": insects,
        "fungi": fungi,
        "bats": extract_bat_data(),
        # the bird count trends carry the rat index for context, from the same
        # spreadsheets the pest animal page reads
        "fiveMbc": extract_5mbc_data(extract_tti_data()),
    }


# ── Campground (Newbook) ──────────────────────────────────────────────────────

def _camp_season_year(d: datetime.date) -> int:
    """Seasons run late October to late April; July starts the next one."""
    return d.year if d.month >= 7 else d.year - 1


def _camp_label(year: int) -> str:
    return f"{year % 100:02d}-{(year + 1) % 100:02d}"


def _newbook_bookings(creds: dict, auth: tuple, start: datetime.date, end: datetime.date) -> list[dict]:
    """Bookings with a night between start and end, each cut down to CAMP_KEEP."""
    rows, seen, offset = [], set(), 0
    while True:
        body = {"region": creds["region"], "api_key": creds["api_key"],
                "period_from": f"{start} 00:00:00", "period_to": f"{end} 23:59:59",
                "list_type": "staying", "data_offset": offset, "data_limit": 1000}
        try:
            resp = SESSION.post(NEWBOOK_URL + "bookings_list", json=body, auth=auth, timeout=300)
        except requests.RequestException as e:
            # Type only: the message could quote the request.
            raise RuntimeError(f"Newbook request failed: {type(e).__name__}") from None
        reply = resp.json()
        if str(reply.get("success")).lower() != "true":
            raise RuntimeError(f"Newbook bookings_list: HTTP {resp.status_code} {reply.get('message')}")
        batch = [{k: b.get(k) for k in CAMP_KEEP} for b in reply.get("data") or []]
        reply = None
        # Guard against the offset being ignored: stop when a page adds nothing new
        new = [b for b in batch if b["booking_id"] not in seen]
        seen.update(b["booking_id"] for b in new)
        rows += new
        if len(batch) < 1000 or not new:
            return rows
        offset += len(batch)


def _newbook_sites(creds: dict, auth: tuple) -> list[dict]:
    """Every site's category and the nights it was open, removed sites included."""
    body = {"region": creds["region"], "api_key": creds["api_key"], "data_limit": 1000}
    try:
        resp = SESSION.post(NEWBOOK_URL + "sites_list", json=body, auth=auth, timeout=120)
    except requests.RequestException as e:
        raise RuntimeError(f"Newbook request failed: {type(e).__name__}") from None
    reply = resp.json()
    if str(reply.get("success")).lower() != "true":
        raise RuntimeError(f"Newbook sites_list: HTTP {resp.status_code} {reply.get('message')}")
    day = lambda v, default: datetime.date.fromisoformat(str(v)[:10]) if v else default
    sites = [{"category": s.get("category_name") or "Unknown",
              "from": day(s.get("opened_on"), datetime.date.min),
              "to": day(s.get("closed_on"), datetime.date.max)}
             for s in reply.get("data") or []]
    for cat, n, opened, closed in CAMP_REMOVED_SITES:
        sites += [{"category": cat, "from": day(opened, None), "to": day(closed, None)}] * n
    return sites


def _camp_open_sites(sites: list[dict], d: datetime.date) -> Counter:
    """Sites open for booking on night d, by category, after closures."""
    c = Counter(s["category"] for s in sites if s["from"] <= d < s["to"])
    for a, b, cats in CAMP_CLOSURES:
        if datetime.date.fromisoformat(a) <= d <= datetime.date.fromisoformat(b):
            for k in c:
                if cats is None or k in cats:
                    c[k] = 0
    return c


def _camp_occupancy(nights: pd.DataFrame, sites: list[dict],
                    start: datetime.date, end: datetime.date) -> dict:
    """Site nights booked against site nights open, start to end inclusive.

    Same sum as Newbook's Occupancy Report: sites × nights, less closures.
    Monthly arrays run July → June. Weekend = Friday and Saturday nights.
    `nightly` has sites booked and open for each night from start, all sites.
    """
    days = [start + datetime.timedelta(days=i) for i in range((end - start).days + 1)]
    cap = {d: _camp_open_sites(sites, d) for d in days}
    occ = nights[(nights["date"] >= start) & (nights["date"] <= end)]
    weekend = lambda d: d.weekday() in (4, 5)

    def block(cat=None):
        sel = occ if cat is None else occ[occ["category"] == cat]
        open_on = lambda d: sum(cap[d].values()) if cat is None else cap[d][cat]
        avail, booked = [0] * 12, [0] * 12
        for d in days:
            avail[(d.month - 7) % 12] += open_on(d)
        for m, n in sel.groupby(sel["date"].map(lambda d: (d.month - 7) % 12)).size().items():
            booked[int(m)] = int(n)
        return {"siteNights": sum(booked), "available": sum(avail),
                "monthlySiteNights": booked, "monthlyAvailable": avail,
                "weekendSiteNights": int(sel["date"].map(weekend).sum()),
                "weekendAvailable": sum(open_on(d) for d in days if weekend(d))}

    # More sites booked than open on a night means a site count or closure is off
    over = [(d, c, n) for (d, c), n in occ.groupby(["date", "category"]).size().items()
            if n > cap[d][c]]
    if over:
        log.warning(f"  {len(over)} nights with more sites booked than open, e.g. "
                    + ", ".join(f"{d} {c} {n} > {cap[d][c]}" for d, c, n in over[:3]))
    cats = sorted(set().union(*cap.values()) | set(occ["category"]))
    booked = occ.groupby("date").size()
    return {"all": block(), "byCategory": {c: block(c) for c in cats},
            "nightly": {"from": start.isoformat(),
                        "booked": [int(booked.get(d, 0)) for d in days],
                        "open": [sum(cap[d].values()) for d in days]}}


def _camp_totals(nights: pd.DataFrame) -> dict:
    return {
        "guestNights": int(nights["guests"].sum()),
        "bookings": int(nights["booking"].nunique()),
        "siteNights": len(nights),
        **{age: int(nights[age].sum()) for age in CAMP_AGES},
    }


def _camp_ahead(ahead_rows: list[dict], year: int, today: datetime.date,
                sites: list[dict] | None, from_first_booked: bool = False) -> dict | None:
    """Booked ahead for one season: nights from today to its end, as booked at
    this run. Counts only, same fields as the season figures. None if nothing
    is booked.

    from_first_booked: start at the first booked night instead of today. For a
    season not yet open (bookings open in August, guests come from late
    October), so the closed months aren't counted as nights open."""
    ahead = pd.DataFrame(ahead_rows)
    if ahead.empty:
        return None
    ahead = ahead[ahead["date"].map(_camp_season_year) == year].copy()
    if ahead.empty:
        return None
    ahead["guests"] = ahead[list(CAMP_AGES)].sum(axis=1)
    start = max(today, ahead["date"].min()) if from_first_booked else today
    end = max(datetime.date(year + 1, 4, 30), ahead["date"].max())
    days = [start + datetime.timedelta(days=i) for i in range((end - start).days + 1)]
    per_night = ahead.groupby("date")
    guests = per_night["guests"].sum().reindex(days, fill_value=0)
    booked = per_night.size().reindex(days, fill_value=0)
    unconf = ahead[ahead["unconfirmed"]]
    # People booked: each booking's party counted once (its rows repeat it per night)
    parties = ahead.drop_duplicates("booking")
    return {
        "from": start.isoformat(),
        **_camp_totals(ahead),
        "people": {"total": int(parties["guests"].sum()),
                   **{age: int(parties[age].sum()) for age in CAMP_AGES}},
        "unconfirmedBookings": int(unconf["booking"].nunique()),
        "unconfirmedPeople": int(parties[parties["unconfirmed"]]["guests"].sum()),
        "unconfirmedGuestNights": int(unconf["guests"].sum()),
        "busiest": {"date": guests.idxmax().isoformat(), "guests": int(guests.max())},
        "byCategory": {cat: _camp_totals(dc) for cat, dc in ahead.groupby("category")},
        "daily": [int(v) for v in guests],
        # Sites booked and open each night, all sites (open is None without
        # a site list from Newbook)
        "booked": [int(v) for v in booked],
        "open": [sum(_camp_open_sites(sites, d).values()) for d in days] if sites else None,
    }


def extract_campground_data() -> dict | None:
    """Guest numbers per season, month, day, site category and age group.

    A guest night is one person on site for one night, so a family of four
    staying two nights is eight. Nights from today on are not counted yet.
    None keeps the page's last good data.
    """
    if not NEWBOOK_CREDS.exists():
        log.warning(f"  No Newbook credentials at {NEWBOOK_CREDS.relative_to(HERE)}")
        return None
    creds = json.loads(NEWBOOK_CREDS.read_text(encoding="utf-8"))
    # UTF-8 bytes: requests defaults to latin-1, which can't encode the macron in the username
    auth = (creds["username"].encode("utf-8"), creds["password"].encode("utf-8"))
    today = datetime.date.today()

    bookings = {}
    try:
        for y in range(CAMP_FIRST_SEASON, _camp_season_year(today) + 1):
            for b in _newbook_bookings(creds, auth, datetime.date(y, 7, 1), datetime.date(y + 1, 6, 30)):
                bookings[b["booking_id"]] = b
    except Exception:
        log.exception("  Newbook fetch failed — campground.html left as it was")
        return None
    log.info(f"  Newbook: {len(bookings)} bookings, statuses "
             f"{dict(Counter(str(b['booking_status']) for b in bookings.values()))}")
    # Occupancy is left out rather than the page kept back if this fails
    try:
        sites = _newbook_sites(creds, auth)
        log.info(f"  Newbook: sites now {dict(_camp_open_sites(sites, today))}")
    except Exception:
        log.exception("  Newbook sites_list failed — occupancy left out")
        sites = None

    # Nights already passed go in rows; nights from today on go in ahead_rows,
    # shown on the page as "booked ahead", never mixed into the season figures
    rows, ahead_rows = [], []
    for b in bookings.values():
        status = str(b["booking_status"]).lower()
        if any(s in status for s in CAMP_SKIP_STATUS):
            continue
        try:
            arr = datetime.date.fromisoformat(str(b["booking_arrival"])[:10])
            dep = datetime.date.fromisoformat(str(b["booking_departure"])[:10])
        except ValueError:
            log.warning(f"  Booking {b['booking_id']} has unreadable dates — skipped")
            continue
        ages = {age: int(b[field] or 0) for age, field in CAMP_AGES.items()}
        n = arr
        while n < dep:
            row = {"date": n, "booking": b["booking_id"],
                   "category": b["category_name"] or "Unknown", **ages}
            if n < today:
                rows.append(row)
            else:
                # Unconfirmed = payment not cleared yet; counted, and reported apart
                ahead_rows.append({**row, "unconfirmed": "unconfirmed" in status})
            n += datetime.timedelta(days=1)
    # An empty answer from a feed is not the same as nothing being there.
    if not rows:
        log.warning("  Newbook returned no occupied nights — campground.html left as it was")
        return None
    df = pd.DataFrame(rows)
    df["guests"] = df[list(CAMP_AGES)].sum(axis=1)
    df["year"] = df["date"].map(_camp_season_year)

    seasons, years = [], []
    for y, ds in df.groupby("year"):
        start = min(datetime.date(y, 10, 1), ds["date"].min())
        end = max(datetime.date(y + 1, 4, 30), ds["date"].max())
        to = min(end, today - datetime.timedelta(days=1))
        days = [start + datetime.timedelta(days=i) for i in range((to - start).days + 1)]
        daily = ds.groupby("date")["guests"].sum().reindex(days, fill_value=0)
        monthly = ds.groupby(ds["date"].map(lambda d: (d.month - 7) % 12))["guests"].sum()
        s = {
            "season": _camp_label(int(y)),
            "from": start.isoformat(),
            "to": to.isoformat(),
            "inProgress": to < end,
            **_camp_totals(ds),
            "busiest": {"date": daily.idxmax().isoformat(), "guests": int(daily.max())},
            "daily": [int(v) for v in daily],
            # Jul → Jun
            "monthly": [int(monthly.get(i, 0)) for i in range(12)],
            "byCategory": {cat: _camp_totals(dc) for cat, dc in ds.groupby("category")},
        }
        # A season still under way is compared with the last one at the same point
        # Open from the first night with guests to the last (or yesterday, for a
        # season under way): the closed months either side aren't counted
        if sites:
            s["occupancy"] = _camp_occupancy(ds, sites, ds["date"].min(),
                                             to if s["inProgress"] else ds["date"].max())
        prev = df[df["year"] == y - 1]
        if s["inProgress"] and not prev.empty:
            cut = datetime.date(y - 1, 10, 1) + (to - datetime.date(y, 10, 1))
            s["prevToDate"] = _camp_totals(prev[prev["date"] <= cut])
            if sites and prev["date"].min() <= cut:
                s["prevToDate"]["occupancy"] = _camp_occupancy(
                    prev, sites, prev["date"].min(), min(cut, prev["date"].max()))["all"]
        seasons.append(s)
        years.append(int(y))
        occ = s.get("occupancy", {}).get("all")
        log.info(f"  {s['season']}: {s['guestNights']} guest nights, {s['bookings']} bookings, "
                 f"{s['siteNights']} site nights"
                 + (f", {occ['siteNights'] / occ['available']:.2%} occupied" if occ and occ["available"] else "")
                 + (" (so far)" if s["inProgress"] else ""))

    # Every earlier season at the same point as the one under way (same number
    # of days since 1 October), for the report's season-so-far table. Bookings
    # and stays need the booking ids, so this is done here, not in the page.
    current = [(y, s) for y, s in zip(years, seasons) if s["inProgress"]]
    if current:
        cy, cs = current[-1]
        since_oct = datetime.date.fromisoformat(cs["to"]) - datetime.date(cy, 10, 1)
        for y, s in zip(years, seasons):
            cut = datetime.date(y, 10, 1) + since_oct
            dp = df[(df["year"] == y) & (df["date"] <= cut)]
            if y >= cy or dp.empty:
                continue
            daily = dp.groupby("date")["guests"].sum()
            s["atSamePoint"] = {
                "to": cut.isoformat(),
                **_camp_totals(dp),
                "busiest": {"date": daily.idxmax().isoformat(), "guests": int(daily.max())},
            }

        # Booked ahead for the season under way
        ahead = _camp_ahead(ahead_rows, cy, today, sites)
        if ahead:
            cs["ahead"] = ahead
            log.info(f"  {cs['season']} booked ahead: {ahead['people']['total']} people, {ahead['guestNights']} guest nights, "
                     f"{ahead['bookings']} bookings ({ahead['unconfirmedBookings']} unconfirmed)")

    # No season under way, but bookings open for the next one (bookings open
    # in August, the first guests come in late October): that season has no
    # nights yet, so its bookings go out on their own as "upcoming"
    upcoming = None
    ny = _camp_season_year(today)
    if not current and ny not in years:
        upcoming = _camp_ahead(ahead_rows, ny, today, sites, from_first_booked=True)
        if upcoming:
            upcoming["season"] = _camp_label(ny)
            log.info(f"  {upcoming['season']} upcoming, booked so far: {upcoming['people']['total']} people, {upcoming['guestNights']} guest nights, "
                     f"{upcoming['bookings']} bookings ({upcoming['unconfirmedBookings']} unconfirmed)")

    return {
        "upcoming": upcoming,
        "generated": datetime.datetime.now().isoformat(),
        "categories": sorted(df["category"].unique().tolist()),
        "seasons": seasons,
        # Sites open today, by category (None if sites_list failed)
        "sites": dict(sorted(_camp_open_sites(sites, today).items())) if sites else None,
    }


# ── HTML injection ─────────────────────────────────────────────────────────────

def _replace_block(html: str, start_marker: str, end_marker: str, new_content: str) -> str:
    pattern = (
        rf"(/\* {re.escape(start_marker)} \*/\n)"
        rf".*?"
        rf"(\n\s*/\* {re.escape(end_marker)} \*/)"
    )
    replacement = rf"\g<1>{new_content}\g<2>"
    result, n = re.subn(pattern, replacement, html, flags=re.DOTALL)
    if n == 0:
        log.warning(f"Marker /* {start_marker} */ not found — skipping")
    return result


def inject_into_html(swim: dict, river: dict) -> None:
    if not HTML_PATH.exists():
        log.error(f"{HTML_PATH} does not exist — skipping injection.")
        return
    html = HTML_PATH.read_text(encoding="utf-8")
    html = _replace_block(
        html, "SWIM_DATA_START", "SWIM_DATA_END",
        f"const SWIM_DATA = {json.dumps(swim, indent=2, ensure_ascii=False)};"
    )
    html = _replace_block(
        html, "RIVER_DATA_START", "RIVER_DATA_END",
        f"const RIVER_DATA = {json.dumps(river, indent=2, ensure_ascii=False)};"
    )
    HTML_PATH.write_text(html, encoding="utf-8")
    log.info(f"Updated {HTML_PATH}")


def inject_into_pco_html(pco: dict) -> None:
    block = f"const PCO_DATA = {json.dumps(pco, indent=2, ensure_ascii=False)};"
    for path in PCO_HTML_PATHS:
        if not path.exists():
            log.warning(f"{path} does not exist — skipping.")
            continue
        html = path.read_text(encoding="utf-8")
        html = _replace_block(html, "PCO_DATA_START", "PCO_DATA_END", block)
        path.write_text(html, encoding="utf-8")
        log.info(f"Updated {path}")


def inject_into_pest_plant_html(data: dict) -> None:
    block = f"const PEST_PLANT_DATA = {json.dumps(data, indent=2, ensure_ascii=False)};"
    for path in PEST_PLANT_HTML_PATHS:
        if not path.exists():
            log.warning(f"{path} does not exist — skipping.")
            continue
        html = path.read_text(encoding="utf-8")
        html = _replace_block(html, "PEST_PLANT_DATA_START", "PEST_PLANT_DATA_END", block)
        path.write_text(html, encoding="utf-8")
        log.info(f"Updated {path}")


def inject_into_bio_html(data: dict) -> None:
    if not BIO_HTML_PATH.exists():
        log.warning(f"{BIO_HTML_PATH} does not exist — skipping.")
        return
    block = f"const BIO_DATA = {json.dumps(data, indent=2, ensure_ascii=False)};"
    html = BIO_HTML_PATH.read_text(encoding="utf-8")
    html = _replace_block(html, "BIO_DATA_START", "BIO_DATA_END", block)
    BIO_HTML_PATH.write_text(html, encoding="utf-8")
    log.info(f"Updated {BIO_HTML_PATH}")


def inject_into_camp_html(data: dict) -> None:
    if not CAMP_HTML_PATH.exists():
        log.warning(f"{CAMP_HTML_PATH} does not exist — skipping.")
        return
    block = f"const CAMP_DATA = {json.dumps(data, indent=2, ensure_ascii=False)};"
    html = CAMP_HTML_PATH.read_text(encoding="utf-8")
    html = _replace_block(html, "CAMP_DATA_START", "CAMP_DATA_END", block)
    CAMP_HTML_PATH.write_text(html, encoding="utf-8")
    log.info(f"Updated {CAMP_HTML_PATH}")


# ── Main ───────────────────────────────────────────────────────────────────────

def main():
    import argparse
    parser = argparse.ArgumentParser(description="Tōtara Reserve dashboard data export")
    parser.add_argument(
        "--only", choices=["river", "pco", "plants", "bio", "camp"],
        help="Run one section only. Default runs all five.",
    )
    only = parser.parse_args().only

    log.info("=== Totara Reserve Data Export ===")

    if only in (None, "river"):
        log.info("--- LAWA Recreational Water Quality ---")
        df   = _get_lawa_dataframe()
        swim = extract_swim_data(df)

        log.info("--- Hilltop River Level / Flow ---")
        river = extract_river_data()

        log.info("--- Injecting into river-management.html ---")
        inject_into_html(swim, river)

    if only in (None, "pco"):
        log.info("--- PCO / Predator Control (requires ArcGIS Pro env) ---")
        pco = extract_pco_data()
        if pco:
            log.info("--- Rodent Tracking Tunnel Index (TTI) ---")
            tti = extract_tti_data()
            if tti:
                pco["tti"] = tti
            log.info("--- Injecting into predator-control.html + pest-animal-header.html ---")
            inject_into_pco_html(pco)
        else:
            log.warning("PCO data unavailable — predator-control.html not updated.")

    if only in (None, "plants"):
        log.info("--- Pest Plant Control (requires ArcGIS Pro env) ---")
        plants = extract_pest_plant_data()
        if plants:
            inject_into_pest_plant_html(plants)
        else:
            log.warning("Pest plant data unavailable — pest-plant-*.html not updated.")

    if only in (None, "bio"):
        log.info("--- Biodiversity (eBird, iNaturalist, bat monitoring, 5MBC) ---")
        bio = extract_biodiversity_data()
        if bio:
            inject_into_bio_html(bio)

    if only in (None, "camp"):
        log.info("--- Campground (Newbook) ---")
        camp = extract_campground_data()
        if camp:
            inject_into_camp_html(camp)

    log.info("=== Done ===")


if __name__ == "__main__":
    main()
