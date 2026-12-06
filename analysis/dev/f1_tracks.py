"""F1 Track geometry definitions and GeoJSON loaders.

Completely isolated module: no dependency on Kafka, Avro, or any other analysis files.
Provides pre-baked F1 and local tracks plus generic GeoJSON loading.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Sequence


@dataclass(frozen=True)
class Segment:
    target_kph: float
    radius_m: float | None
    turn: int  # +1 left, -1 right, 0 straight


@dataclass(frozen=True)
class Piece:
    segment: Segment
    length_m: float
    heading0_deg: float
    north0_m: float
    east0_m: float
    start_m: float


# Local directory of tracks
TRACKS_DIR = Path(__file__).resolve().parent / "tracks"


# Fallback embedded Red Bull Ring coordinates (Spielberg, Austria ~4.3 km)
# Famous for very sharp Turn 3 (Remus hairpin, ~135°), Turn 1 (Castrol Edge, ~90°), and Turn 4 (Gösser).
RED_BULL_RING_COORDS: list[list[float]] = [
    [14.765119, 47.220023], [14.763977, 47.219817], [14.761148, 47.219294],
    [14.760953, 47.219284], [14.760823, 47.219364], [14.760604, 47.219652],
    [14.759911, 47.220288], [14.759159, 47.221014], [14.758568, 47.221655],
    [14.758029, 47.222287], [14.757147, 47.223593], [14.756904, 47.223941],
    [14.756531, 47.224351], [14.755957, 47.224828], [14.755004, 47.225478],
    [14.754122, 47.226077], [14.754069, 47.226157], [14.754075, 47.226242],
    [14.754176, 47.226284], [14.754407, 47.226312], [14.755129, 47.226369],
    [14.755851, 47.226388], [14.756597, 47.226383], [14.757307, 47.226336],
    [14.75813, 47.226246],  [14.760645, 47.225916], [14.761793, 47.225813],
    [14.764273, 47.225742], [14.764475, 47.225695], [14.764599, 47.225601],
    [14.764646, 47.225497], [14.764634, 47.225388], [14.764569, 47.225285],
    [14.764321, 47.225044], [14.764125, 47.224884], [14.763764, 47.224667],
    [14.763368, 47.224521], [14.762888, 47.224413], [14.762367, 47.224356],
    [14.761823, 47.22438],  [14.75971, 47.224611],  [14.759426, 47.224587],
    [14.759195, 47.224531], [14.758994, 47.224436], [14.758816, 47.224309],
    [14.758704, 47.224158], [14.758644, 47.223993], [14.758633, 47.223842],
    [14.758668, 47.223677], [14.758733, 47.223555], [14.759757, 47.222339],
    [14.759929, 47.222211], [14.760201, 47.222094], [14.760515, 47.222046],
    [14.760817, 47.222065], [14.761136, 47.222155], [14.761332, 47.222263],
    [14.761533, 47.222433], [14.761722, 47.222598], [14.761924, 47.222739],
    [14.762166, 47.222852], [14.76245, 47.222966],  [14.762847, 47.223065],
    [14.763261, 47.223126], [14.76654, 47.223173],  [14.769062, 47.223215],
    [14.769328, 47.223211], [14.769588, 47.223149], [14.769802, 47.223041],
    [14.769973, 47.222895], [14.770103, 47.222702], [14.770618, 47.221523],
    [14.770648, 47.221415], [14.770618, 47.221335], [14.770559, 47.221273],
    [14.770358, 47.221165], [14.770092, 47.221057], [14.769748, 47.220939],
    [14.769358, 47.220826], [14.768896, 47.220722], [14.765119, 47.220023]
]


AVAILABLE_F1_TRACKS = {
    "red_bull_ring": "red_bull_ring.geojson",
    "monaco": "monaco.geojson",
    "monza": "monza.geojson",
    "pwr": "pwr_wroclaw.geojson",
}


def load_coordinates_from_geojson(geojson_path: str | Path) -> list[list[float]]:
    """Extract coordinates from a GeoJSON FeatureCollection LineString."""
    with open(geojson_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    for feature in data.get("features", []):
        geometry = feature.get("geometry", {})
        if geometry.get("type") == "LineString":
            return geometry.get("coordinates", [])
    raise ValueError(f"No LineString geometry found in {geojson_path}")


def get_track_coordinates(name_or_path: str) -> list[list[float]]:
    """Retrieve track coordinates by name or path with embedded fallbacks."""
    # 1. Check if name is in AVAILABLE_F1_TRACKS
    if name_or_path in AVAILABLE_F1_TRACKS:
        filename = AVAILABLE_F1_TRACKS[name_or_path]
        candidate_paths = [
            TRACKS_DIR / filename,
            Path(__file__).resolve().parent / filename,
        ]
        for p in candidate_paths:
            if p.exists():
                return load_coordinates_from_geojson(p)
        # Fallback for red_bull_ring
        if name_or_path == "red_bull_ring":
            return RED_BULL_RING_COORDS

    # 2. Check if it's a direct file path
    p = Path(name_or_path)
    if p.exists():
        return load_coordinates_from_geojson(p)

    raise ValueError(
        f"Unknown track '{name_or_path}'. Choose from {list(AVAILABLE_F1_TRACKS.keys())} or provide a valid .geojson path."
    )


def build_pieces_from_coordinates(
    coords: Sequence[Sequence[float]],
    max_speed_kph: float = 175.0,
    max_lat_accel: float = 7.0,
) -> tuple[tuple[Piece, ...], float, float, float]:
    """Convert GPS coordinates (lon, lat) into driving pieces with speeds and radius.

    Returns: (pieces, perimeter_m, start_lat, start_lon)
    """
    if len(coords) < 3:
        raise ValueError("A closed circuit needs at least 3 coordinates")

    start_lon, start_lat = coords[0][0], coords[0][1]
    meters_per_deg_lat = 111_320.0
    meters_per_deg_lon = meters_per_deg_lat * math.cos(math.radians(start_lat))

    # Convert to local Cartesian coordinates (meters relative to start)
    pts_m: list[tuple[float, float]] = []
    for lon, lat in coords:
        n = (lat - start_lat) * meters_per_deg_lat
        e = (lon - start_lon) * meters_per_deg_lon
        pts_m.append((n, e))

    # Remove duplicated closing point if present for segment building
    if math.hypot(pts_m[-1][0] - pts_m[0][0], pts_m[-1][1] - pts_m[0][1]) < 1.0:
        pts_m = pts_m[:-1]

    n_pts = len(pts_m)
    raw_segs: list[tuple[float, float, float, float]] = []
    for i in range(n_pts):
        next_i = (i + 1) % n_pts
        dn = pts_m[next_i][0] - pts_m[i][0]
        de = pts_m[next_i][1] - pts_m[i][1]
        length = math.hypot(dn, de)
        heading = math.degrees(math.atan2(de, dn)) % 360.0
        raw_segs.append((length, heading, pts_m[i][0], pts_m[i][1]))

    pieces: list[Piece] = []
    cursor_m = 0.0

    for i in range(n_pts):
        length, heading, n0, e0 = raw_segs[i]
        next_heading = raw_segs[(i + 1) % n_pts][1]
        prev_heading = raw_segs[(i - 1 + n_pts) % n_pts][1]

        dh_next = (next_heading - heading + 180.0) % 360.0 - 180.0
        dh_prev = (heading - prev_heading + 180.0) % 360.0 - 180.0

        # Estimate curvature from the direction change at both ends of the edge.
        # This spreads sharp GPS vertices over adjacent segments and avoids steering
        # sign flicker when a chicane switches direction. Compass heading increases
        # clockwise, therefore negative curvature is a left turn.
        prev_length = raw_segs[(i - 1 + n_pts) % n_pts][0]
        next_length = raw_segs[(i + 1) % n_pts][0]
        signed_turn_rad = math.radians(dh_prev + dh_next)
        curvature_span_m = max(0.5 * prev_length + length + 0.5 * next_length, 0.1)
        curvature = signed_turn_rad / curvature_span_m
        if abs(curvature) > 0.0 and abs(math.degrees(signed_turn_rad)) >= 1.0:
            turn = 1 if curvature < 0.0 else -1
            radius_m = 1.0 / abs(curvature)
            target_kph = min(max_speed_kph, max(35.0, math.sqrt(max_lat_accel * radius_m) * 3.6))
        else:
            radius_m = None
            turn = 0
            target_kph = max_speed_kph

        pieces.append(
            Piece(
                segment=Segment(target_kph, radius_m, turn),
                length_m=length,
                heading0_deg=heading,
                north0_m=n0,
                east0_m=e0,
                start_m=cursor_m,
            )
        )
        cursor_m += length

    return tuple(pieces), cursor_m, start_lat, start_lon
