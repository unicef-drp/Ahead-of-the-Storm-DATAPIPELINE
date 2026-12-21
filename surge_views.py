#!/usr/bin/env python3
"""
Storm Surge Views Module

Storm surge impact views (tile, admin, facility, per-member and tile-member
bitmask) built from the per-cell surge table written by
TC-ECMWF-Forecast-Pipeline's step 5c:

    surge/{STORM}_{YYYYMMDDTHHZ}_surge.parquet

One row per coastal cell flooded by at least one ensemble member, with
columns cell_row, cell_col, longitude, latitude (cell centre) and one column
member_<n> per member holding the maximum surge depth above ground (m) over
all lead times (NaN or 0 where that member does not flood the cell). Member
51 is the control forecast, as everywhere else in this pipeline.

Surge is storm-keyed (one table per storm and forecast cycle), like wind and
gust, but its input is a set of points, like river flood, not envelope
polygons. The views therefore follow river's convention:

    - a cell belongs to the zoom-14 tile that contains it ('within');
    - a member hits a tile at a threshold when at least one of its cells in
      that tile has a depth >= the threshold;
    - tile probability = number of members hitting the tile / 51, carried as
      a uint64 member bitmask per tile (bit m-1 <=> member m), the same
      schema as the wind/gust tile-member bitmask views;
    - E_<col> = tile value * probability, the same data_cols loop as wind;
    - a tile counts in full as soon as surge reaches it (no weighting by the
      flooded share of the tile);
    - a facility takes the probability of the tile that contains it, as in
      river flood, so tile and facility views agree by construction.

No CCI, people/children in need or JSON report for surge, same as gust and
river flood. Outputs mirror the wind/gust directories with a '_surge'
suffix and an 's'-prefixed threshold token in cm ('s100' = 1 m), so a parser
that assumes wind semantics never picks them up.

Module structure:
    SURGE_THRESHOLDS_CM, surge_threshold_token
    surge_member_columns, assign_cells_to_tiles, calculate_surge_tile_bitmask
    create_surge_tile_view, create_surge_admin_view,
        create_surge_facility_view, create_surge_tracks_view
    save_surge_* functions
    create_surge_views_in_country (per-country orchestration)
"""

import logging
import os
import re
from typing import Callable, Dict, Iterable, List, Optional, Tuple

import geopandas as gpd
import numpy as np
import pandas as pd

from gigaspatial.generators import GeometryBasedZonalViewGenerator
from gigaspatial.core.io.writers import write_dataset

from pipeline_shared import (
    data_store,
    ROOT_DATA_DIR,
    VIEWS_DIR,
    data_cols,
    POPULATION_COLS,
    sum_cols,
    avg_cols,
    _OPTIONAL_SUM_COLS,
    _optional_sum,
    FULL_ENSEMBLE_SIZE,
)
from sparse_output import (
    describe_reduction,
    sparsify_facility_frame,
    sparsify_tile_frame,
)

logger = logging.getLogger(__name__)

# =============================================================================
# CONSTANTS
# =============================================================================
# Surge depth thresholds above ground, in cm (integers, so they can be used as
# dict keys and file name tokens the same way wind thresholds in kt are).
SURGE_THRESHOLDS_CM = (50, 100, 200, 300)

# Columns of the surge table that hold one member's depth (m).
_MEMBER_COLUMN = re.compile(r'^member_(\d+)$')

# Tile columns summed per member in the per-member (tracks) view, same set and
# same order as the wind tracks view (create_tracks_view_from_envelopes()).
_TRACK_TILE_COLUMNS = ['population', 'adolescent_population', 'school_age_population',
                       'infant_population', 'built_surface_m2']

# Facility types: (key used in file names and track columns, track column name).
FACILITY_TYPES = {
    'school': 'severity_schools',
    'hc': 'severity_hcs',
    'shelter': 'severity_num_shelters',
    'wash': 'severity_num_wash',
}

# View directories written for one country/storm/date, used by the caller's
# stale-file cleanup.
SURGE_VIEW_DIRS = ['school_views_surge', 'hc_views_surge', 'shelter_views_surge', 'wash_views_surge',
                   'mercator_views_surge', 'admin_views_surge', 'track_views_surge',
                   'track_tile_bitmask_views_surge']


def surge_threshold_token(threshold_cm) -> str:
    """File name token of a surge threshold: 's100' for 1 m."""
    return f"s{int(threshold_cm)}"


def _empty_bitmask_frame() -> pd.DataFrame:
    """Empty tile-member bitmask frame, same schema as the non-empty one."""
    return pd.DataFrame({'tile_id': pd.Series(dtype='string'), 'bits': pd.Series(dtype='uint64')})


def _popcount_u64(bits_arr: np.ndarray) -> np.ndarray:
    """Number of set bits of each uint64 value (SWAR bit trick, vectorized).
    Same helper as impact_analysis._popcount_u64, repeated here so this module
    does not import impact_analysis at load time."""
    x = bits_arr.astype(np.uint64)
    x = x - ((x >> np.uint64(1)) & np.uint64(0x5555555555555555))
    x = (x & np.uint64(0x3333333333333333)) + ((x >> np.uint64(2)) & np.uint64(0x3333333333333333))
    x = (x + (x >> np.uint64(4))) & np.uint64(0x0f0f0f0f0f0f0f0f)
    return ((x * np.uint64(0x0101010101010101)) >> np.uint64(56)).astype(np.uint64)


# =============================================================================
# CELLS -> TILES -> MEMBER BITMASK
# =============================================================================
def surge_member_columns(df_cells: pd.DataFrame) -> List[Tuple[int, str]]:
    """
    (member number, column name) for every member_<n> column of the surge
    table, sorted by member number. Member numbers outside 1..FULL_ENSEMBLE_SIZE
    (51) raise: the probability denominator is the fixed ensemble size, so a
    member 52 would push a tile's probability above 1 (the uint64 bitmask
    itself holds up to 64 members).
    """
    members = []
    for col in df_cells.columns:
        m = _MEMBER_COLUMN.match(str(col))
        if m:
            members.append((int(m.group(1)), col))
    bad = [n for n, _ in members if not 1 <= n <= FULL_ENSEMBLE_SIZE]
    if bad:
        raise ValueError(f"Surge table has member numbers outside 1..{FULL_ENSEMBLE_SIZE}: {bad}")
    return sorted(members)


def assign_cells_to_tiles(df_cells: pd.DataFrame, gdf_tiles: gpd.GeoDataFrame) -> pd.Series:
    """
    tile_id of each surge cell, for the cells whose centre falls inside one of
    the country's tiles ('within', same predicate as river flood's pixel-to-tile
    join). Cells outside the country's tile grid are dropped, which is also what
    restricts a storm-wide surge table to one country.

    The result is indexed by the POSITION of the cell in df_cells (0..n-1), not
    by df_cells.index, so it stays correct for any index. A cell centre exactly
    on a tile edge matches no tile under 'within' and is dropped, the same as
    river flood's pixel join; tiles do not overlap, so no cell matches two.

    Cells are first cut down to the bounding box of the country's tiles with a
    plain numpy mask, so a storm-wide table (every country's coast) does not
    build and join millions of points per country.
    """
    if df_cells.empty or gdf_tiles.empty:
        return pd.Series(dtype=object, name='tile_id')
    tiles = gdf_tiles[['tile_id', 'geometry']]
    points_crs = 'EPSG:4326'
    if tiles.crs is not None and tiles.crs != points_crs:
        tiles = tiles.to_crs(points_crs)
    min_x, min_y, max_x, max_y = tiles.total_bounds
    lon = df_cells['longitude'].to_numpy(dtype=np.float64)
    lat = df_cells['latitude'].to_numpy(dtype=np.float64)
    in_bounds = (lon >= min_x) & (lon <= max_x) & (lat >= min_y) & (lat <= max_y)
    positions = np.flatnonzero(in_bounds)
    if positions.size == 0:
        return pd.Series(dtype=object, name='tile_id')
    points = gpd.GeoDataFrame(
        index=positions,
        geometry=gpd.points_from_xy(lon[positions], lat[positions]),
        crs=points_crs,
    )
    joined = gpd.sjoin(points, tiles, how='inner', predicate='within')
    # Tiles do not overlap, so this is a no-op for a real grid; it only keeps
    # one tile per cell if a malformed (overlapping) grid ever matches two.
    joined = joined[~joined.index.duplicated(keep='first')]
    return joined['tile_id']


def calculate_surge_tile_bitmask(df_cells: pd.DataFrame, gdf_tiles: gpd.GeoDataFrame,
                                 thresholds_cm: Iterable[int] = SURGE_THRESHOLDS_CM,
                                 cell_tiles: Optional[pd.Series] = None) -> Dict[int, pd.DataFrame]:
    """
    Per-tile, per-member surge bitmask for each threshold.

    Args:
        df_cells: surge table (longitude, latitude, member_<n> depths in m).
        gdf_tiles: the country's zoom-14 tiles ('tile_id', 'geometry').
        thresholds_cm: surge depth thresholds in cm.
        cell_tiles: optional, an already computed assign_cells_to_tiles()
            result for the same inputs.

    Returns:
        dict {threshold_cm: DataFrame['tile_id' (string), 'bits' (uint64)]},
        one row per tile hit by at least one member (bit m-1 set <=> member m
        has a depth >= threshold in at least one cell of the tile). A
        threshold no member reaches gets an empty frame with the same schema,
        the same sparse convention as calculate_tile_member_bitmask() for
        wind and gust.
    """
    thresholds_cm = [int(t) for t in thresholds_cm]
    if cell_tiles is None:
        cell_tiles = assign_cells_to_tiles(df_cells, gdf_tiles)
    if cell_tiles.empty:
        return {th: _empty_bitmask_frame() for th in thresholds_cm}

    members = surge_member_columns(df_cells)
    # cell_tiles is indexed by the position of each cell in df_cells.
    positions = cell_tiles.index.to_numpy()
    tile_codes, tile_ids = pd.factorize(cell_tiles.to_numpy())
    order = np.argsort(tile_codes, kind='stable')
    sorted_codes = tile_codes[order]
    starts = np.flatnonzero(np.r_[True, sorted_codes[1:] != sorted_codes[:-1]])
    group_tile_ids = tile_ids[sorted_codes[starts]]

    # One pass per member over a single float32 vector of the country's cells,
    # all thresholds at once, so memory stays at a few (cells,) vectors however
    # many members there are. Depths are float32 in the table, so the thresholds
    # are cast to float32 to compare like with like (a stored 0.7 m reaches a
    # 70 cm threshold). NaN compares False: a member without data never hits.
    thresholds_f32 = {th: np.float32(th / 100.0) for th in thresholds_cm}
    cell_bits = {th: np.zeros(len(positions), dtype=np.uint64) for th in thresholds_cm}
    for number, col in members:
        depth = df_cells[col].to_numpy(dtype=np.float32)[positions]
        member_bit = np.uint64(1) << np.uint64(number - 1)
        for th in thresholds_cm:
            cell_bits[th][depth >= thresholds_f32[th]] |= member_bit

    out = {}
    for th in thresholds_cm:
        tile_bits = np.bitwise_or.reduceat(cell_bits[th][order], starts)
        nonzero = tile_bits != 0
        if not nonzero.any():
            out[th] = _empty_bitmask_frame()
            continue
        out[th] = pd.DataFrame({
            'tile_id': pd.array(np.asarray(group_tile_ids)[nonzero].astype(str), dtype='string'),
            'bits': tile_bits[nonzero].astype(np.uint64),
        })
    return out


def _tile_probability(bm_df: pd.DataFrame, all_tile_ids: pd.Series,
                      num_ensembles: int = FULL_ENSEMBLE_SIZE) -> pd.Series:
    """Probability per tile (members hitting the tile / 51), over the full grid."""
    if bm_df is None or bm_df.empty:
        return pd.Series(0.0, index=all_tile_ids.to_numpy())
    counts = pd.Series(_popcount_u64(bm_df['bits'].to_numpy()).astype(float),
                       index=bm_df['tile_id'].astype(str).to_numpy())
    return counts.reindex(all_tile_ids.astype(str).to_numpy(), fill_value=0.0) / float(num_ensembles)


# =============================================================================
# VIEWS
# =============================================================================
def create_surge_tile_view(gdf_tiles: gpd.GeoDataFrame, bm_df: pd.DataFrame,
                           tiles_viewer=None) -> pd.DataFrame:
    """
    Tile impact view for one surge threshold: 'zone_id', 'probability' and
    the full E_* breakdown, the same columns as a wind/gust mercator view
    (create_mercator_view_from_envelopes()), poverty columns last.

    Args:
        gdf_tiles: the country's mercator tiles (load_mercator_view()).
        bm_df: this threshold's calculate_surge_tile_bitmask() frame.
        tiles_viewer: optional GeometryBasedZonalViewGenerator over the same
            gdf_tiles, reused across thresholds (its view is reset first).

    Raises:
        ValueError: gdf_tiles is missing a POPULATION_COLS column, the same
            hard-fail guard as the wind and river tile views.
    """
    missing = [c for c in POPULATION_COLS if c not in gdf_tiles.columns]
    if missing:
        raise ValueError(
            f"gdf_tiles is missing {missing}, run '--type patch --columns {' '.join(missing)}' "
            f"for this country before surge tile impact views can be computed."
        )
    if tiles_viewer is not None:
        tiles_viewer._view = None
    else:
        tiles_viewer = GeometryBasedZonalViewGenerator(zone_data=gdf_tiles, zone_id_column='tile_id')

    probs = _tile_probability(bm_df, gdf_tiles['tile_id'])
    probs.index = gdf_tiles['tile_id'].to_numpy()
    tiles_viewer.add_variable_to_view(probs, 'probability')
    df_view = tiles_viewer.to_dataframe()

    for col in data_cols:
        if col in df_view.columns:
            df_view[f"E_{col}"] = df_view[col] * df_view['probability']
        else:
            df_view[f"E_{col}"] = np.nan
    df_view = df_view.drop(columns=[c for c in data_cols if c in df_view.columns])

    if 'zone_id' not in df_view.columns:
        if df_view.index.name:
            df_view = df_view.reset_index()
            first_col = df_view.columns[0]
            if first_col != 'zone_id':
                df_view = df_view.rename(columns={first_col: 'zone_id'})
        else:
            df_view = df_view.reset_index(names=['zone_id'])

    pov_cols = [c for c in ['moderate_poverty_prob', 'severe_poverty_prob'] if c in df_view.columns]
    if pov_cols:
        df_view = df_view[[c for c in df_view.columns if c not in pov_cols] + pov_cols]
    return df_view


def create_surge_admin_view(gdf_admin: gpd.GeoDataFrame, gdf_tiles: gpd.GeoDataFrame,
                            tile_view: pd.DataFrame) -> pd.DataFrame:
    """
    Admin rollup of one threshold's surge tile view: E_* summed, index columns
    and probability averaged over the region's tiles, the same aggregation as
    the wind and river flood admin views.

    Args:
        gdf_admin: admin regions of this level ('tile_id' = admin id, 'name').
        gdf_tiles: tiles carrying this level's admin id in 'id' (the
            per-level tiles the wind admin pass already builds).
        tile_view: create_surge_tile_view() result for this threshold.
    """
    if 'id' not in gdf_tiles.columns:
        raise ValueError(
            "Mercator view missing admin IDs. Admin IDs are added during "
            "initialization. Re-initialize the country or check the mercator view file."
        )
    name_by_id = (gdf_admin.set_index('tile_id')['name'].to_dict()
                  if 'name' in gdf_admin.columns else {})
    if not name_by_id:
        logger.warning("Admin GeoDataFrame missing 'name' column, admin region names will be NaN")

    df_view = tile_view.copy()
    id_mapping = gdf_tiles.set_index('tile_id')['id'].to_dict()
    df_view['id'] = df_view['zone_id'].map(lambda x: id_mapping.get(x, x))
    df_view = df_view.drop(columns=['zone_id'], errors='ignore')

    agg_dict = {col: (_optional_sum if col in _OPTIONAL_SUM_COLS else 'sum')
                for col in sum_cols if col in df_view.columns}
    agg_dict.update({col: 'mean' for col in avg_cols if col in df_view.columns})

    agg = df_view.groupby('id').agg(agg_dict).reset_index().rename(columns={'id': 'tile_id'})
    agg['name'] = agg['tile_id'].map(name_by_id)
    missing_names = int(agg['name'].isna().sum())
    if missing_names:
        logger.warning(f"  {missing_names} admin region(s) have no name mapping in surge admin view")
    return agg


def create_surge_facility_view(gdf_facilities: gpd.GeoDataFrame, facility_tile_map: pd.DataFrame,
                               tile_view: pd.DataFrame, id_column: str) -> gpd.GeoDataFrame:
    """
    Facility impact view for one threshold: every facility attribute column,
    'zone_id' (the facility id) and 'probability', taken from the tile that
    contains the facility (create_river_facility_view() convention). A
    facility with no tile assignment gets 0.0.

    Args:
        gdf_facilities: deduplicated, type-filtered facilities (unbuffered).
        facility_tile_map: assign_facilities_to_tiles() result (id_column,
            'tile_id'), computed once per country.
        tile_view: create_surge_tile_view() result for this threshold.
        id_column: 'school_id_giga' or 'osm_id'.
    """
    tile_probs = tile_view.set_index('zone_id')['probability']
    merged = gdf_facilities.merge(facility_tile_map, on=id_column, how='left')
    merged['probability'] = merged['tile_id'].map(tile_probs).fillna(0.0)
    return merged.drop(columns=['tile_id']).rename(columns={id_column: 'zone_id'})


def prepare_surge_track_inputs(gdf_tiles: gpd.GeoDataFrame,
                               facility_tile_maps: Optional[Dict[str, pd.DataFrame]] = None
                               ) -> Tuple[pd.DataFrame, Dict[str, Optional[pd.Series]]]:
    """
    The per-country inputs of create_surge_tracks_view(), built once and reused
    for every threshold: the tile columns summed per member as a plain
    DataFrame indexed by string tile_id (no geometry, so no GeoDataFrame copy
    per threshold), and the number of facilities per tile for each facility type
    (None when the country has no data for that type).
    """
    facility_tile_maps = facility_tile_maps or {}
    tile_ids = gdf_tiles['tile_id'].astype(str).to_numpy()
    tile_values = pd.DataFrame(
        {c: gdf_tiles[c].to_numpy(dtype=float) for c in _TRACK_TILE_COLUMNS if c in gdf_tiles.columns},
        index=tile_ids,
    )
    # reindex() below needs a unique index; a repeated tile_id keeps its first row.
    tile_values = tile_values[~tile_values.index.duplicated(keep='first')]
    facility_counts = {}
    for ftype, col in FACILITY_TYPES.items():
        fmap = facility_tile_maps.get(ftype)
        if fmap is None or fmap.empty:
            facility_counts[col] = None
        else:
            facility_counts[col] = fmap['tile_id'].dropna().astype(str).value_counts()
    return tile_values, facility_counts


def create_surge_tracks_view(gdf_tiles: gpd.GeoDataFrame, bm_df: pd.DataFrame,
                             facility_tile_maps: Optional[Dict[str, pd.DataFrame]] = None,
                             prepared: Optional[Tuple[pd.DataFrame, Dict[str, Optional[pd.Series]]]] = None
                             ) -> pd.DataFrame:
    """
    Per-member view for one threshold: one row per member that reaches the
    threshold in at least one tile of the country, 'zone_id' = member number,
    the number of facilities in the tiles that member hits (severity_schools,
    severity_hcs, severity_num_shelters, severity_num_wash; NaN when the
    country has no data for that facility type), and the sums over those
    tiles: severity_population, severity_adolescent_population,
    severity_school_age_population, severity_infant_population,
    severity_built_surface_m2. Same columns in the same order as the wind
    tracks view, without the envelope geometry (surge has none). Unlike wind,
    a member that reaches no tile has no row (and a threshold no member
    reaches gives an empty frame), and a member whose tiles are all NaN for a
    column gets NaN there.

    Args:
        gdf_tiles: the country's mercator tiles.
        bm_df: this threshold's calculate_surge_tile_bitmask() frame.
        facility_tile_maps: optional {facility type: assign_facilities_to_tiles()
            result} for the keys of FACILITY_TYPES; a missing or empty entry
            gives NaN for that type.
        prepared: optional prepare_surge_track_inputs() result for the same
            gdf_tiles and facility_tile_maps; build it once and pass it in
            when calling this for several thresholds.
    """
    columns = (['zone_id'] + list(FACILITY_TYPES.values())
               + [f'severity_{c}' for c in _TRACK_TILE_COLUMNS])
    if bm_df is None or bm_df.empty:
        return pd.DataFrame({c: pd.Series(dtype='int64' if c == 'zone_id' else 'float64') for c in columns})

    tile_values_all, facility_count_series = (
        prepared if prepared is not None else prepare_surge_track_inputs(gdf_tiles, facility_tile_maps))
    bits = bm_df['bits'].to_numpy(dtype=np.uint64)
    tile_ids = bm_df['tile_id'].astype(str).to_numpy()
    tile_values = tile_values_all.reindex(tile_ids)
    facility_counts = {
        col: (None if counts is None else counts.reindex(tile_ids, fill_value=0).to_numpy(dtype=float))
        for col, counts in facility_count_series.items()
    }

    all_bits = np.bitwise_or.reduce(bits)
    rows = []
    for m in range(1, FULL_ENSEMBLE_SIZE + 1):
        bit = np.uint64(1) << np.uint64(m - 1)
        if not (all_bits & bit):
            continue
        covered = (bits & bit) != 0
        row = {'zone_id': m}
        for col, counts in facility_counts.items():
            row[col] = float(counts[covered].sum()) if counts is not None else np.nan
        for c in _TRACK_TILE_COLUMNS:
            vals = (tile_values[c].to_numpy(dtype=float) if c in tile_values.columns
                    else np.full(len(tile_ids), np.nan))
            row[f'severity_{c}'] = float(np.nansum(vals[covered])) if np.isfinite(vals[covered]).any() else np.nan
        rows.append(row)
    return pd.DataFrame(rows, columns=columns)


# =============================================================================
# SAVE FUNCTIONS
# =============================================================================
def _views_path(dir_name: str, file_name: str) -> str:
    return os.path.join(ROOT_DATA_DIR, VIEWS_DIR, dir_name, file_name)


def save_surge_tile_view(df, country, storm, date, threshold_cm, zoom_level):
    """mercator_views_surge/{country}_{storm}_{date}_s{cm}_{zoom}.csv (sparse)."""
    file_name = f"{country}_{storm}_{date}_{surge_threshold_token(threshold_cm)}_{zoom_level}.csv"
    try:
        frame = sparsify_tile_frame(df).reset_index(drop=True)
        logger.info(f"    Sparse surge tile view {file_name}: {describe_reduction(df, frame)}")
    except Exception as e:
        frame = df
        logger.warning(f"    Sparse surge tile view {file_name} not applied, writing the dense file: {e}")
    out_path = _views_path('mercator_views_surge', file_name)
    write_dataset(frame, data_store, out_path)
    return out_path


def save_surge_admin_view(df, country, storm, date, threshold_cm, admin_level=1):
    """admin_views_surge/{country}_{storm}_{date}_s{cm}_admin{level}.csv"""
    file_name = f"{country}_{storm}_{date}_{surge_threshold_token(threshold_cm)}_admin{admin_level}.csv"
    out_path = _views_path('admin_views_surge', file_name)
    write_dataset(df, data_store, out_path)
    return out_path


def save_surge_facility_view(gdf, facility_type, country, storm, date, threshold_cm):
    """{school,hc,shelter,wash}_views_surge/{country}_{storm}_{date}_s{cm}.parquet
    (zero-probability rows dropped; the file is written even when empty)."""
    if facility_type not in FACILITY_TYPES:
        raise ValueError(f"Unknown facility type '{facility_type}' (expected one of {list(FACILITY_TYPES)})")
    file_name = f"{country}_{storm}_{date}_{surge_threshold_token(threshold_cm)}.parquet"
    try:
        frame = sparsify_facility_frame(gdf).reset_index(drop=True)
        logger.debug(f"    Sparse surge {facility_type} view {file_name}: {describe_reduction(gdf, frame)}")
    except Exception as e:
        frame = gdf
        logger.warning(f"    Sparse surge {facility_type} view {file_name} not applied, writing the dense file: {e}")
    out_path = _views_path(f'{facility_type}_views_surge', file_name)
    write_dataset(frame, data_store, out_path)
    return out_path


def save_surge_tracks_view(df, country, storm, date, threshold_cm):
    """track_views_surge/{country}_{storm}_{date}_s{cm}.parquet"""
    file_name = f"{country}_{storm}_{date}_{surge_threshold_token(threshold_cm)}.parquet"
    out_path = _views_path('track_views_surge', file_name)
    write_dataset(df, data_store, out_path)
    return out_path


def save_surge_tile_bitmask_view(df, country, storm, date, threshold_cm):
    """track_tile_bitmask_views_surge/{country}_{storm}_{date}_s{cm}.parquet"""
    file_name = f"{country}_{storm}_{date}_{surge_threshold_token(threshold_cm)}.parquet"
    out_path = _views_path('track_tile_bitmask_views_surge', file_name)
    write_dataset(df, data_store, out_path)
    return out_path


# =============================================================================
# PER-COUNTRY ORCHESTRATION
# =============================================================================
def create_surge_views_in_country(country: str, storm: str, date: str, df_cells: pd.DataFrame, zoom: int,
                                  gdf_tiles: gpd.GeoDataFrame,
                                  admin_inputs: Optional[Dict[int, Tuple[gpd.GeoDataFrame, gpd.GeoDataFrame]]] = None,
                                  facilities: Optional[Dict[str, Tuple[gpd.GeoDataFrame, str]]] = None,
                                  thresholds_cm: Iterable[int] = SURGE_THRESHOLDS_CM,
                                  heartbeat: Optional[Callable[[], None]] = None) -> Tuple[int, set]:
    """
    Create and save every surge view of one country for one storm forecast.

    Takes the base layers the caller has already loaded for wind (tiles,
    per-level admin inputs, facilities), so the same function serves the wind
    job and a separate surge job alike.

    Args:
        country: ISO3 code.
        storm: storm name (track id).
        date: forecast date, YYYYMMDDHHMMSS.
        df_cells: the storm's surge table (get_surge_cells()).
        zoom: tile zoom level (file name token only).
        gdf_tiles: the country's mercator tiles.
        admin_inputs: {admin_level: (gdf_admin, gdf_tiles carrying that
            level's admin id in 'id')}.
        facilities: {facility type ('school', 'hc', 'shelter', 'wash'):
            (deduplicated, type-filtered GeoDataFrame, id column)}.
        thresholds_cm: surge thresholds, cm.
        heartbeat: optional zero-arg callable invoked after each save step.

    Returns:
        (files_written, written_paths): number of files written and their
        paths (for the caller's stale-file cleanup).
    """
    # lazy: impact_analysis imports this module
    from impact_analysis import assign_facilities_to_tiles, project_tiles_for_facility_assignment

    heartbeat = heartbeat or (lambda: None)
    admin_inputs = admin_inputs or {}
    facilities = facilities or {}
    thresholds_cm = [int(t) for t in thresholds_cm]
    files_written = 0
    written_paths = set()

    cell_tiles = assign_cells_to_tiles(df_cells, gdf_tiles)
    logger.info(f"    Surge: {len(cell_tiles):,} of {len(df_cells):,} flooded cell(s) fall in {country}")
    bitmask_views = calculate_surge_tile_bitmask(df_cells, gdf_tiles, thresholds_cm, cell_tiles=cell_tiles)

    # Tiles
    tiles_viewer = GeometryBasedZonalViewGenerator(zone_data=gdf_tiles, zone_id_column='tile_id')
    tile_views = {}
    for th in thresholds_cm:
        tile_views[th] = create_surge_tile_view(gdf_tiles, bitmask_views[th], tiles_viewer=tiles_viewer)
        written_paths.add(save_surge_tile_view(tile_views[th], country, storm, date, th, zoom))
        written_paths.add(save_surge_tile_bitmask_view(bitmask_views[th], country, storm, date, th))
        files_written += 2
    heartbeat()

    # Admin levels
    for level, (gdf_admin, gdf_tiles_level) in sorted(admin_inputs.items()):
        for th in thresholds_cm:
            admin_view = create_surge_admin_view(gdf_admin, gdf_tiles_level, tile_views[th])
            written_paths.add(save_surge_admin_view(admin_view, country, storm, date, th, admin_level=level))
            files_written += 1
        heartbeat()

    # Facilities: tile assignment once per type, reused for every threshold. The
    # tile grid is reprojected once per country and shared by every type (river
    # flood does the same), not once per type that has an unmatched facility;
    # coastal facilities just outside a tile are the usual unmatched case.
    facility_tile_maps = {}
    tiles_proj = (project_tiles_for_facility_assignment(gdf_tiles)
                  if any(g is not None and not g.empty for g, _ in facilities.values()) else None)
    for ftype, (gdf_fac, id_column) in facilities.items():
        if gdf_fac is None or gdf_fac.empty:
            continue
        fmap = assign_facilities_to_tiles(gdf_fac, gdf_tiles, id_column, tiles_proj=tiles_proj)
        facility_tile_maps[ftype] = fmap
        for th in thresholds_cm:
            view = create_surge_facility_view(gdf_fac, fmap, tile_views[th], id_column)
            written_paths.add(save_surge_facility_view(view, ftype, country, storm, date, th))
            files_written += 1
        heartbeat()

    # Per-member views: the tile and facility inputs are prepared once, not per threshold
    track_inputs = prepare_surge_track_inputs(gdf_tiles, facility_tile_maps)
    for th in thresholds_cm:
        tracks = create_surge_tracks_view(gdf_tiles, bitmask_views[th], facility_tile_maps, prepared=track_inputs)
        written_paths.add(save_surge_tracks_view(tracks, country, storm, date, th))
        files_written += 1
    heartbeat()

    hit = {th: int(_popcount_u64(np.array([np.bitwise_or.reduce(bm['bits'].to_numpy(dtype=np.uint64))]))[0])
           if not bm.empty else 0 for th, bm in bitmask_views.items()}
    logger.info(f"    Created surge views for {country}: members reaching each threshold "
                + ", ".join(f"{th / 100:g} m: {n}/{FULL_ENSEMBLE_SIZE}" for th, n in hit.items()))
    return files_written, written_paths
