# Ahead of the Storm: Data Processing Setup Guide

## Related Repositories
- **[Ahead-of-the-Storm](https://github.com/unicef-drp/Ahead-of-the-Storm)**: Dash web application for visualizing hurricane impact forecasts. The application displays interactive maps, probabilistic analysis, and impact reports based on pre-processed hurricane data
- **[TC-ECMWF-Forecast-Pipeline](https://github.com/unicef-drp/TC-ECMWF-Forecast-Pipeline)**: Pipeline for processing ECMWF BUFR tropical cyclone and wind forecast data

## GitHub Action Workflows
**[GitHub Actions Workflows](README_GITHUB_ACTIONS.md)**: Guide for using GitHub Actions to manage countries and trigger pipeline runs

### 1. Manage Country Status
[![Manage Country Status](https://github.com/unicef-drp/Ahead-of-the-Storm-DATAPIPELINE/actions/workflows/manage-country-status.yml/badge.svg)](https://github.com/unicef-drp/Ahead-of-the-Storm-DATAPIPELINE/actions/workflows/manage-country-status.yml)

### 2. Initialize New Country
[![Initialize New Country](https://github.com/unicef-drp/Ahead-of-the-Storm-DATAPIPELINE/actions/workflows/initialize-country.yml/badge.svg)](https://github.com/unicef-drp/Ahead-of-the-Storm-DATAPIPELINE/actions/workflows/initialize-country.yml)

### 3. Update Country Config
[![Update Country Config](https://github.com/unicef-drp/Ahead-of-the-Storm-DATAPIPELINE/actions/workflows/update-country-config.yml/badge.svg)](https://github.com/unicef-drp/Ahead-of-the-Storm-DATAPIPELINE/actions/workflows/update-country-config.yml)

### 4. Process Past Storms
[![Process Past Storms](https://github.com/unicef-drp/Ahead-of-the-Storm-DATAPIPELINE/actions/workflows/process-past-storms.yml/badge.svg)](https://github.com/unicef-drp/Ahead-of-the-Storm-DATAPIPELINE/actions/workflows/process-past-storms.yml)

### 5. Patch Country Columns
[![Patch Country Columns](https://github.com/unicef-drp/Ahead-of-the-Storm-DATAPIPELINE/actions/workflows/patch-columns.yml/badge.svg)](https://github.com/unicef-drp/Ahead-of-the-Storm-DATAPIPELINE/actions/workflows/patch-columns.yml)

---

## Prerequisites

1. **Python 3.11+** installed
2. **Virtual environment** activated (`.venv`)
3. **Environment variables** configured in `.env` file
   - Start from the provided example: `cp sample_env.txt .env`
   - Edit values to match the environment (Snowflake, optional Azure)

### Environment setup (recommended)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

### Required environment variables

- RESULTS_DIR (default: `results`)
- STORMS_FILE (default: `storms.json`)
- ROOT_DATA_DIR (default: `geodb`)
- VIEWS_DIR (default: `aos_views`)
- SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD, SNOWFLAKE_WAREHOUSE, SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA
- DATA_PIPELINE_DB (`LOCAL` by default; use `BLOB` for Azure, `SNOWFLAKE` for Snowflake stage): where THIS repo's own output/cache is written
  - If `BLOB`, also set: `ACCOUNT_URL`, `SAS_TOKEN`, `CONTAINER_NAME`
  - If `SNOWFLAKE`, also set: `SNOWFLAKE_STAGE_NAME` (stage must exist in the database/schema)
- HAZARD_DATA_SOURCE (`BLOB` by default; use `LOCAL` for the TC pipeline's local-disk output or `SNOWFLAKE` to read upstream hurricane wind/gust/tracks/precip data from Snowflake): independent of `DATA_PIPELINE_DB`, mainly a local development convenience
  - If `LOCAL`, also set: `HAZARD_LOCAL_WIND_DIR`, `HAZARD_LOCAL_TRACKS_DIR`, `HAZARD_LOCAL_MET_DIR` (point at TC-ECMWF-Forecast-Pipeline's own local output directories)
  - If `BLOB`, also set: `HAZARD_BLOB_ACCOUNT_URL`, `HAZARD_BLOB_SAS_TOKEN`, `HAZARD_BLOB_CONTAINER` (separate from this app's own `ACCOUNT_URL`/`SAS_TOKEN` above)

### API tokens
- GIGA_SCHOOL_LOCATION_API_KEY (required to fetch school locations)
- HEALTHSITES_API_KEY (required to fetch health center locations)
- GEOREPO_API_KEY (optional, preferred)
- GEOREPO_USER_EMAIL (optional, required if using GEOREPO_API_KEY)


## Step 1: Initialize Base Data

This step creates the mercator tile views and admin level views with demographic and infrastructure data for each country. The pipeline uses direct country boundary checks with a 100km buffer, eliminating the need for a separate bounding box file. Countries are specified when initializing.

**Command:**
```bash
python main_pipeline.py --type initialize
```

**Parameters:**
- `--zoom` (default: 14): Zoom level for mercator tiles
- `--rewrite` (default: 0): Set to 1 to rewrite existing views, 0 to skip if they exist
- `--countries`: List of country codes (e.g., `TWN` for Taiwan, or `DOM VNM` for multiple countries)
- `--admin` (default: 1): Admin levels to initialize, space-separated (e.g., `--admin 1 2` to create both admin1 and admin2 base parquets). Logs an error and skips gracefully if a requested level is unavailable in GeoRepo.

**What it does:**
- Creates mercator tiles for each country at specified zoom level
- Creates admin level views for each country (default: admin1; use `--admin 1 2` for admin1 + admin2)
- Downloads and aggregates demographic data (WorldPop: total population, school-age, infants, adolescent (15-19y))
- Downloads and aggregates infrastructure data (GHSL built surface, SMOD settlement)
- Fetches school locations (via GIGA API)
- Fetches health center locations (via HealthSites API)
- Fetches emergency shelter locations (via OSM Overpass, `social_facility=shelter`)
- Fetches WASH infrastructure locations (via OSM Overpass: drinking water, toilets, water works, pumping stations, etc.)
- Saves base views to `geodb/aos_views/mercator_views/` and `geodb/aos_views/admin_views/`

**Custom data overrides:** Any data source can be replaced with a custom CSV file placed at `geodb/custom/<COUNTRY>_<type>.csv` (e.g. `PNG_shelters.csv`, `PNG_health_centers.csv`). Custom files take priority over all API/raster sources and are never overwritten by the pipeline. See `custom_data/README.md` for schemas and examples.

**Note:** This process can take 30-60 minutes and downloads several GB of data. It only needs to be run once, or when adding new countries.

**Requirements:**
- GIGA_SCHOOL_LOCATION_API_KEY and HEALTHSITES_API_KEY must be set
- Network access to data sources (WorldPop, GHSL, SMOD, GIGA, HealthSites)


## Step 2: Process Storm Data

Once initialized, run the pipeline to process hurricane data from Snowflake.

**Command:**
```bash
python main_pipeline.py --type update
```

**Parameters:**
- `--type` (default: update): Pipeline mode (initialize, update, or patch)
- `--time_delta` (default: 2): Number of days in the past to consider storms for analysis
- `--date` (optional): Process only storms on a specific date (YYYY-MM-DD format, e.g., `2025-11-10`). Overrides `time_delta`.
- `--storm` (optional): Process only a specific storm (e.g., `FUNG-WONG`). Can be combined with `--date`.
- `--rewrite` (default: 0): Set to 1 to force reprocessing of existing storms, 0 to skip already processed
- `--countries`: List of country codes to process (e.g., `TWN` or `DOM VNM`)
- `--zoom` (default: 14): Zoom level for tiles
- `--skip-analysis`: Skip the analysis step
- `--skip-gust`: Skip gust envelope processing even if gust data is available (wind processing is unaffected)
- `--skip-surge`: Skip storm surge processing even if a surge table is available (wind processing is unaffected)
- `--skip-precip`: Skip precipitation/runoff analysis even if MET_FORECASTS data is available (storm processing is unaffected)
- `--skip-river-flood`: Skip GloFAS river-flood analysis even if RIVER_FORECASTS data is available (storm processing is unaffected)

**What it does:**
- Connects to Snowflake and retrieves available storm data
- Filters storms by time delta or specific date/storm (if provided)
- For each storm/forecast combination:
  - Loads hurricane envelope data
  - **Per-country filtering**: Checks each country individually with a 100km buffer
  - **Only processes affected countries**: If a storm affects Taiwan but not Vietnam, only Taiwan is processed
  - Creates per-facility impact views for schools, health centers, shelters, and WASH infrastructure
  - Creates tile-level and admin-level impact views
  - Calculates Child Cyclone Index (CCI) values
  - Saves views to the configured data store (local/Azure/Snowflake)
  - Records processed storms in `storms.json` (`DATA_PIPELINE_DB=LOCAL`/`BLOB`) or the
    `TC_PIPELINE_RUN_LOG` Snowflake table (`DATA_PIPELINE_DB=SNOWFLAKE`). The `storms.json` /
    `TC_PIPELINE_RUN_LOG` split applies to the manual `--type update` CLI; the production Databricks
    schedulers run with `DATA_PIPELINE_DB=BLOB` and track runs in `TC_PIPELINE_RUN_LOG` (see below)

**Process Flow** (`DATA_PIPELINE_DB=LOCAL`/`BLOB` shown; with `DATA_PIPELINE_DB=SNOWFLAKE`, the
`TC_PIPELINE_RUN_LOG` table takes the place of `storms.json` at every step below, same logic):
1. Reads `storms.json` to track which storms have been processed
2. Queries Snowflake for new storms
3. Filters by time delta or specific date/storm (if provided)
4. For each storm not yet processed (or if `rewrite=1`):
   - Loads envelope data (wind impact areas at different thresholds)
   - **Per-country intersection check**: For each specified country:
     - Creates a 100km buffer around the country boundary
     - Checks if storm envelopes intersect the buffered zone
     - Only processes countries that are actually affected
   - Creates impact views for each affected country:
     - Per-facility impact views: schools, health centers, shelters, WASH (probability per wind threshold)
     - Tile-level impact views (expected impacts per mercator tile)
     - Admin-level impact views (aggregated to each initialized admin level)
     - CCI views (Child Cyclone Index values)
     - Track views (severity metrics per ensemble member)
     - Gust views: the same per-facility, tile, admin, and track views mirrored for wind gust
       envelopes (17-70 m/s thresholds), written to separate `*_views_gust/` directories with a
       `g`-prefixed threshold token. Runs automatically whenever gust data exists for the
       storm/forecast (disable with `--skip-gust`). No CCI or vulnerability views for
       gust; see `FILE_STRUCTURE.md` for the full gust file reference.
     - Storm surge views: per-facility, tile, admin, per-member and tile-member bitmask views
       from the surge table written by TC-ECMWF-Forecast-Pipeline
       (`surge/{STORM}_{YYYYMMDD}T{HH}Z_surge.parquet`: maximum surge depth per coastal cell and
       ensemble member), for depth thresholds of 0.5, 1, 2 and 3 m, written to separate
       `*_views_surge/` directories with an `s`-prefixed threshold token in cm (`s100` = 1 m).
       Same tile-based convention as river flood: a member floods a tile when at least one of its
       cells in the tile reaches the threshold, the whole tile counts (an upper bound of the exposure,
       see `FILE_STRUCTURE.md`), and a facility takes the probability of its tile. Runs in the same
       per-country call as wind, right after wind is saved, whenever a surge table exists (disable
       with `--skip-surge`). Affected people and
       facilities only: no CCI, vulnerability or JSON report for surge. See `surge_views.py` and
       `FILE_STRUCTURE.md`.
   - Marks storm as processed in `storms.json`
5. Sequentially after storm processing completes (not filtered by `--storm`), storm-independent
   precip/runoff analysis (`run_precip_analysis()`) runs once per invocation, against the
   *latest* `MET_FORECASTS` tp/ro Zarr forecast by default, or against the `MET_FORECASTS` row for
   the exact calendar date if `--date` is passed (mirrors wind/gust's own exact-date-match
   backfill behavior):
   - tp exceedance-probability tiles/admin/facility views (moderate/heavy/extreme mm thresholds,
     4 accumulation windows: 6h/24h/72h/120h)
   - ro/tp ratio exceedance-probability tiles/admin/facility views (0.3/0.6 runoff-coefficient
     tiers, same 4 windows)
   - Facility-level exposure (schools/HCs/shelters/WASH) is routed through each facility's
     containing mercator tile rather than sampled independently, since precip's native ~0.25°
     grid is far coarser than a tile, this guarantees a facility always agrees with the tile it
     physically sits inside
   - Written to `mercator_views_precip/`, `mercator_views_precipratio/`, `admin_views_precip/`,
     `admin_views_precipratio/`, and 8 facility directories
     (`{school,hc,shelter,wash}_views_{precip,precipratio}/`)
   - Disable with `--skip-precip`. A precip failure never affects storm (wind/gust) processing's
     exit code and vice versa. No CCI or vulnerability views for precip; see
     `FILE_STRUCTURE.md` for the full precip file reference.
6. Sequentially after that, storm-independent river-flood analysis (`run_river_flood_analysis()`) runs
   once per invocation, against the *latest* `RIVER_FORECASTS` row per RP tier by default (or the
   exact calendar date if `--date` is passed):
   - Six return-period tiers (rp2/rp5/rp10/rp20/rp50/rp100) x four lead-time steps (24/72/120/168h)
   - GloFAS/JRC flood pixels are ~150m resolution, comparable to a tile or facility footprint, so
     this reuses wind/gust's member-count model, not precip's raster-sampling model: tile
     probability = number of members set in the per-tile member bitmask (aggregated inside DuckDB
     by `river_tile_source.py`) divided by 51; admin probability is rolled up from the tiles;
     **facility-level probability and `below_min_basin` are taken from the facility's containing
     tile** (no per-facility buffer test), the same routing precip uses
   - Each RP tier's global flooded-pixel Parquet file is downloaded once per (tier, date) (the
     compact `extent_bymask_rpN` file is preferred, `extent_rpN_bymember` is the fallback), then
     aggregated per tile inside DuckDB (bbox-filtered `read_parquet()`)
   - Written to `mercator_views_river/`, `admin_views_river/`, and 4 facility directories
     (`{school,hc,shelter,wash}_views_river/`)
   - Disable with `--skip-river-flood`. A river-flood failure never affects storm (wind/gust) or
     precip processing's exit code and vice versa. No CCI or vulnerability views for river
     flood; see `FILE_STRUCTURE.md` for the full river-flood file reference.

Requirements:
- Valid Snowflake credentials (`SNOWFLAKE_*`)
- Network access to Snowflake

Note:
- `--skip-analysis` does not bypass Snowflake fetching in the current `update` flow.

**Output Example:**
```
======================================================================
HURRICANE IMPACT ANALYSIS PIPELINE
======================================================================
Storm: BAVI
Forecast Time: 20260702000000
Countries: ['PHL']
Skip Analysis: False
======================================================================
STEP 1: Impact Analysis
--------------------------------------------------
Running impact analysis for BAVI at 20260702000000
Countries: PHL
Loading envelope data from Snowflake...
Loaded 317 envelope records
Loaded 391 gust envelope records
Processing 1 affected country/countries: PHL
Creating impact views for affected countries...
    Processing schools...
    Processing health centers...
    Processing tiles...
    Processing tracks...
Impact analysis completed successfully
======================================================================
```

## Step 3 (optional): Patch Specific Columns

Backfills one or more optional columns in existing mercator and admin parquets without re-running full initialization. Useful when a data source becomes available after the country was first initialized (e.g. RWI data, a custom shelter registry).

**Command:**
```bash
python main_pipeline.py --type patch --countries PNG --columns shelters wash
```

**Supported columns:** `population`, `school_age_population`, `infant_population`, `adolescent_population`, `built_surface_m2`, `smod_class`, `smod_class_l1`, `rwi`, `schools`, `hcs`, `shelters`, `wash`, `vulnerability`, `admin<N>` (e.g. `admin2`, adds a new admin level base parquet without re-initializing)

**Notes:**
- Patching any regular column updates both the mercator parquet and all initialized admin parquets (re-aggregated automatically for every admin level found)
- Patching `admin<N>` (e.g. `--columns admin2`) creates a new admin level base parquet from the existing mercator tiles, useful when a country was initialized with admin1 only and admin2 data is now needed
- `schools`, `hcs`, `shelters`, `wash` re-fetch the full facility location cache (OSM or custom CSV) and recompute per-tile counts; the parquet columns they update are `num_schools`, `num_hcs`, `num_shelters`, `num_wash`
- `vulnerability` patches `moderate_poverty_prob` + `severe_poverty_prob` from `geodb/vulnerability/` (produce that data first with a local fetch script, not tracked in this repo)
- Patching `smod_class` always updates `smod_class_l1` at the same time (derived field)
- Custom CSVs in `geodb/custom/` take priority over raster/API re-processing in patch mode too
- Raises an error if no base mercator parquet exists for the country (must initialize first)

**Via GitHub Actions:** Use the **"Patch Country Columns"** workflow (`.github/workflows/patch-columns.yml`) to patch columns without a local setup. See `README_GITHUB_ACTIONS.md` for details.

---

## How Country Filtering Works

The pipeline uses **per-country filtering** with a **100km buffer** to determine which countries are affected by a storm. Three paths are used, depending on `HAZARD_DATA_SOURCE`:

**Primary (`HAZARD_DATA_SOURCE=SNOWFLAKE`): SQL pre-filter (fast)**
- Queries Snowflake using `ST_DWITHIN` on `PIPELINE_COUNTRIES.COUNTRY_BOUNDARY` against the storm envelope
- Returns ISO codes within 100 km in a single SQL call
- Requires `COUNTRY_BOUNDARY` to be populated; this happens automatically for every country during `--type initialize` (see `write_country_boundary()`), no separate manual step needed

**Primary for any other `HAZARD_DATA_SOURCE`: cached pre-filter**
- Reads `geodb/pipeline_countries_boundaries.parquet` (via `data_store`, so it follows `DATA_PIPELINE_DB`) and does a spatially-indexed join against the storm envelope, zero live network calls
- The cache stores each country's **buffered convex hull**, not its literal boundary, precomputed once whenever `write_country_boundary()` runs (`_update_pipeline_countries_cache()`); an archipelago nation with hundreds of island parts (e.g. Solomon Islands) buffers its literal boundary in tens of seconds, versus under a millisecond for its convex hull
- A convex hull is always equal-or-larger than the real shape, so this can only make a country match slightly more often than the literal boundary would, never less

**Fallback: Python buffer check (if the above returns no result)**
1. **For each country** specified (e.g., `--countries TWN DOM VNM`):
   - Fetches the actual country boundary from UNICEF GeoRepo
   - Applies a 100km buffer around the boundary
   - Checks if storm envelopes intersect this buffered zone

**Only affected countries are processed:**
- If a storm affects Taiwan but not Vietnam, only Taiwan is processed
- This saves time and resources by avoiding unnecessary processing


## Quick Start Summary

```bash
# 1. Initialize base data for a country (one-time setup, takes 30-60 min)
python main_pipeline.py --type initialize --countries TWN

# 1b. Initialize with admin1 + admin2 (for countries with good sub-provincial data)
python main_pipeline.py --type initialize --countries TWN --admin 1 2

# 2. Process storms (run regularly to update with new storm data)
python main_pipeline.py --type update --countries TWN

# 3. Process a specific storm on a specific date
python main_pipeline.py --type update --countries TWN --date 2025-11-10 --storm FUNG-WONG

# 4. Backfill optional columns after data becomes available (no full re-init needed)
python main_pipeline.py --type patch --countries PNG --columns shelters wash

# 5. Add admin2 to a country already initialized with admin1 only
python main_pipeline.py --type patch --countries PNG --columns admin2
```


## Data Storage

The pipeline supports three storage backends (configured via `DATA_PIPELINE_DB`):
- **LOCAL**: Files stored on local filesystem
- **BLOB**: Files stored in Azure Blob Storage (requires `ACCOUNT_URL`, `SAS_TOKEN`, and `CONTAINER_NAME`)
- **SNOWFLAKE**: Files stored in Snowflake internal stage (requires `SNOWFLAKE_STAGE_NAME`)

**Storage locations:**
- **Base mercator views:** `{ROOT_DATA_DIR}/{VIEWS_DIR}/mercator_views/` (e.g., `geodb/aos_views/mercator_views/`)
- **Base admin views:** `{ROOT_DATA_DIR}/{VIEWS_DIR}/admin_views/` (e.g., `geodb/aos_views/admin_views/`)
- **Per-facility impact views:** `{ROOT_DATA_DIR}/{VIEWS_DIR}/school_views/`, `hc_views/`, `shelter_views/`, `wash_views/`
- **Tile impact views:** `{ROOT_DATA_DIR}/{VIEWS_DIR}/mercator_views/`
- **Admin impact views:** `{ROOT_DATA_DIR}/{VIEWS_DIR}/admin_views/`
- **CCI views:** `mercator_views/` and `admin_views/` (with `_cci` suffix)
- **Gust impact views:** `school_views_gust/`, `hc_views_gust/`, `shelter_views_gust/`, `wash_views_gust/`, `mercator_views_gust/`, `admin_views_gust/`, `track_views_gust/` (mirror the wind directories, `g`-prefixed thresholds, no CCI/vulnerability views)
- **Storm surge impact views:** `school_views_surge/`, `hc_views_surge/`, `shelter_views_surge/`, `wash_views_surge/`, `mercator_views_surge/`, `admin_views_surge/`, `track_views_surge/`, `track_tile_bitmask_views_surge/` (mirror the gust directories, `s`-prefixed thresholds in cm, no CCI/vulnerability views)
- **Tile-member bitmask views:** `track_tile_bitmask_views/` (wind), `track_tile_bitmask_views_gust/` (gust), `track_tile_bitmask_views_river/` (river flood), `track_tile_bitmask_views_precip/` (precip): per-z14-tile, per-ensemble-member 64-bit coverage bitmask; see `FILE_STRUCTURE.md` item 20 for the full schema
- **Precip impact views (storm-independent):** `mercator_views_precip/`, `mercator_views_precipratio/` (tile-level), `admin_views_precip/`, `admin_views_precipratio/` (admin-level), `{school,hc,shelter,wash}_views_{precip,precipratio}/` (8 facility-level directories, `.parquet` not `.csv` since these carry real geometry). No CCI/vulnerability views; see `FILE_STRUCTURE.md` for full naming conventions
- **River-flood impact views (storm-independent):** `mercator_views_river/` (tile-level), `admin_views_river/` (admin-level), `{school,hc,shelter,wash}_views_river/` (4 facility-level directories, `.parquet` not `.csv`, no tp/ratio split since river flood has only one hazard variable). No CCI/vulnerability views; see `FILE_STRUCTURE.md` for full naming conventions
- **Custom data overrides:** `{ROOT_DATA_DIR}/custom/`: place `<COUNTRY>_<type>.csv` here (see `custom_data/README.md`)
- **Processed storms:** `{RESULTS_DIR}/{STORMS_FILE}` (default: `results/storms.json`), only used
  by the manual `--type update` CLI with `DATA_PIPELINE_DB=LOCAL`/`BLOB`; the production schedulers
  track the same information in the `TC_PIPELINE_RUN_LOG` Snowflake table instead
- **Raw rasters:** WorldPop, GHSL, SMOD, RWI are cached via giga-spatial's own data-store handlers, which write through the pipeline's configured data store, so they land on the Snowflake stage too when `DATA_PIPELINE_DB=SNOWFLAKE`. Their aggregated per-tile values are permanently stored in the base mercator parquet (`mercator_views/{country}_{zoom}.parquet`) and can be used directly for visualization

See `FILE_STRUCTURE.md` for detailed file structure and naming conventions.

See `README_GITHUB_ACTIONS.md` for GitHub Actions workflows.

---

## Country Management System

The pipeline uses a Snowflake-based country management system to track which countries are active and their initialization status.

### Database Tables

**PIPELINE_COUNTRIES** - Stores country information:
- `COUNTRY_CODE` (VARCHAR(3)): ISO3 country code (e.g., 'TWN')
- `COUNTRY_NAME` (VARCHAR(100)): Full country name
- `ZOOM_LEVEL` (INTEGER): Default zoom level for analysis tiles (usually 14)
- `ACTIVE` (BOOLEAN): Whether the country is active
- `LAST_INITIALIZED` (TIMESTAMP_NTZ): Last initialization timestamp
- `ADDED_DATE` (TIMESTAMP_NTZ): When country was added
- `CENTER_LAT` (FLOAT): Latitude for visualization map center
- `CENTER_LON` (FLOAT): Longitude for visualization map center
- `VIEW_ZOOM` (INTEGER): Zoom level for visualization map (different from analysis ZOOM_LEVEL)
- `NOTES` (VARCHAR(500)): Optional notes
- `TIMEZONE` (VARCHAR): IANA timezone name for local time display in alerts (e.g. `America/Jamaica`), defaults to UTC
- `IS_REGION` (BOOLEAN): Excludes a row from the active-countries list when TRUE (e.g. a regional grouping row rather than a real country)

**PIPELINE_COUNTRY_ZOOM_LEVELS** - Tracks initialization per zoom level:
- `COUNTRY_CODE` (VARCHAR(3)): ISO3 country code
- `ZOOM_LEVEL` (INTEGER): Zoom level
- `LAST_INITIALIZED` (TIMESTAMP_NTZ): When this zoom level was initialized
- Primary key: (COUNTRY_CODE, ZOOM_LEVEL)

### Quick Start: Managing Countries

**Option 1: Initialize via Command Line**
```bash
# Initialize PHL at zoom level 14 (tracking happens automatically)
python main_pipeline.py --type initialize --countries PHL --zoom 14 --rewrite 0
```

**Option 2: Initialize via GitHub Actions** (Recommended for production)
1. Go to GitHub repository → Actions tab
2. Select "Initialize New Country" workflow
3. Click "Run workflow"
4. Fill in: Country Code, Country Name, Zoom Level, Center Lat, Center Lon, View Zoom, Rewrite
5. Click "Run workflow"

**Note:** Map configuration (center coordinates and view zoom) is required for visualization. Use the "Update Country Config" workflow to update these values for existing countries.

**Option 3: Activate/Deactivate Countries**
```bash
# Via GitHub Actions: Use "Manage Country Status" workflow
# Or via Python:
python -c "from country_utils import activate_country; activate_country('PHL')"
python -c "from country_utils import deactivate_country; deactivate_country('PHL')"
```

### Automatic Country Detection

If `--countries` is not provided, the pipeline automatically fetches active countries from the `PIPELINE_COUNTRIES` Snowflake table:

```bash
# Uses active countries from Snowflake table
python main_pipeline.py --type update
```

### Verifying Initialization

```bash
# Check which countries are initialized
python -c "
from country_utils import get_initialized_zoom_levels, get_all_countries_from_snowflake
import pandas as pd

df = get_all_countries_from_snowflake()
print(df[['COUNTRY_CODE', 'COUNTRY_NAME', 'ZOOM_LEVEL', 'LAST_INITIALIZED']].to_string(index=False))
"
```

Or query directly in Snowflake:
```sql
-- View all initialized zoom levels
SELECT * FROM PIPELINE_COUNTRY_ZOOM_LEVELS 
ORDER BY COUNTRY_CODE, ZOOM_LEVEL;

-- View countries and their initialization status
SELECT 
    c.COUNTRY_CODE,
    c.COUNTRY_NAME,
    c.ZOOM_LEVEL as DEFAULT_ZOOM,
    c.LAST_INITIALIZED,
    z.ZOOM_LEVEL as INITIALIZED_ZOOM,
    z.LAST_INITIALIZED as ZOOM_INITIALIZED
FROM PIPELINE_COUNTRIES c
LEFT JOIN PIPELINE_COUNTRY_ZOOM_LEVELS z 
    ON c.COUNTRY_CODE = z.COUNTRY_CODE
WHERE c.ACTIVE = TRUE
ORDER BY c.COUNTRY_CODE, z.ZOOM_LEVEL;
```

---

## Multiple Zoom Levels

The pipeline supports multiple zoom levels per country. Each zoom level creates separate files:

- Base mercator views: `{country}_{zoom_level}.parquet`
- Impact views: `{country}_{storm}_{date}_{wind_threshold}_{zoom_level}.csv`
- CCI views: `{country}_{storm}_{date}_{zoom_level}_cci.csv`

### Adding New Zoom Levels

**Via Command Line:**
```bash
# Initialize Taiwan at zoom level 15
python main_pipeline.py --type initialize --countries TWN --zoom 15 --rewrite 0
# Tracking happens automatically
```

**Via GitHub Actions:**
Use the "Initialize New Country" workflow with an existing country code but a new zoom level.

### Processing with Different Zoom Levels

```bash
# Process with zoom level 14
python main_pipeline.py --type update --countries TWN --zoom 14

# Process with zoom level 15
python main_pipeline.py --type update --countries TWN --zoom 15
```

**Important:** The pipeline will load the base mercator view for the specified zoom level. If it doesn't exist, initialization will be triggered automatically (if `rewrite=0`).

## Production Scheduling

Three separate mechanisms exist in this repo for running the pipeline; only one of them is the
live, recurring production path:

| Mechanism | Status | What it's for |
|---|---|---|
| **Databricks Jobs** | **Live production scheduler** | Recurring, automatic processing of new storm/precip/river data: wind and precip on a fixed 16x/day cron, river on 4 checks/day, plus a separate gust job (currently paused), all running with `DATA_PIPELINE_DB=BLOB` on an existing (not job) cluster for fast startup. See `databricks/README.md`. The wind job finds unprocessed (storm, cycle, country) candidates from the candidate country cache and `TC_PIPELINE_RUN_LOG`. Precip and river process the latest cycle and skip it when `AMBIENT_HAZARD_RUN_LOG` already marks it processed; the wind and precip jobs also do a Blob-only listing precheck first. Each job computes by calling the same pipeline functions this repo's own `main()` uses, and signals completion. |
| **SPCS** (a local deploy script, not tracked in this repo) | Available, not scheduled | Builds and deploys the pipeline image to run as a Snowflake container job. It is not the live scheduling mechanism, only a manual/on-demand run path. |
| **GitHub Actions** (workflows above) | Live, but manual-only | `workflow_dispatch`-triggered one-off operations (initialize a new country, patch columns, reprocess past storms, manage country status), not a recurring pipeline trigger. |
