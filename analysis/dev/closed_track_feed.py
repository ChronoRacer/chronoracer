"""Closed-circuit generator that publishes telemetry batches to Kafka.

Self-contained and independent feed. Simulates a car completing laps on a closed
circuit centerline and publishes batches of sensor readings using the Chronoracer Avro schema.

Publish target (default auto):
  cloud — when OAuth fields in config.json are complete and the client-secret
          env var is set; data goes to the public ingest broker (GCP race).
  local — otherwise; data goes to config broker (default localhost:9092).

Supported track layouts:
  fast           — short rounded rectangle (~0.7 km, ~30 s/lap) for quick tests
  realistic      — 8-corner loop (~4.5 km, ~2:15–2:40 for Corolla Hybrid)
  red_bull_ring  — F1 Austrian Grand Prix (Spielberg ~4.3 km) with sharp hairpins (Turn 3 Remus ~135°, Turn 1, Turn 4)
  monaco         — F1 Monaco Grand Prix (~3.3 km) with ultra-tight Fairmont hairpin, Rascasse, and chicanes
  monza          — F1 Italian Grand Prix (~5.8 km) with high-speed straights and tight chicanes
  pwr            — synthetic closed loop around Wroclaw University of Science and Technology campuses
  <path.geojson> — any custom GeoJSON LineString file
"""

from __future__ import annotations

import argparse
import io
import json
import math
import os
import random
import time
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

try:
    from confluent_kafka import Producer
except ImportError:
    Producer = None  # type: ignore

try:
    from fastavro import parse_schema, schemaless_writer
except ImportError:
    parse_schema = None  # type: ignore
    schemaless_writer = None  # type: ignore

from analysis.dev.f1_tracks import (
    AVAILABLE_F1_TRACKS,
    build_pieces_from_coordinates,
    get_track_coordinates,
)

# ---------------------------------------------------------------------------
# Path Resolution & Schema / Config Loading (Self-Contained)
# ---------------------------------------------------------------------------

DEV_DIR = Path(__file__).resolve().parent
REPO_ROOT = Path(__file__).resolve().parents[2]

SCHEMA_PATH = REPO_ROOT / "core" / "avro" / "sensor_data.avsc"
CONFIG_PATH = DEV_DIR / "config.json"
CHANNELS_PATH = REPO_ROOT / "analysis" / "corolla_channels-2.json"

AVRO_SCHEMA_FALLBACK = {
    "namespace": "com.chronoracer.sensor",
    "type": "record",
    "name": "SensorBatch",
    "fields": [
        {"name": "sensor_id", "type": "string"},
        {"name": "timestamp", "type": {"type": "long", "logicalType": "timestamp-nanos"}},
        {
            "name": "readings",
            "type": {
                "type": "array",
                "items": {
                    "type": "record",
                    "name": "SensorReading",
                    "fields": [
                        {"name": "delta", "type": "int"},
                        {"name": "value", "type": "double"},
                    ],
                },
            },
            "default": [],
        },
    ],
}

if parse_schema is not None:
    if SCHEMA_PATH.exists():
        PARSED_SCHEMA = parse_schema(json.loads(SCHEMA_PATH.read_text(encoding="utf-8")))
    else:
        PARSED_SCHEMA = parse_schema(AVRO_SCHEMA_FALLBACK)
else:
    PARSED_SCHEMA = None

if CONFIG_PATH.exists():
    CONFIG = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
else:
    CONFIG = {
        "broker": "localhost:9092",
        "sensor_topic": "data",
        "batch_window_ms": 500,
        "run": {"tick_ms": 10, "speed_factor": 1.0, "seed": 7},
    }

MAX_DELTA_NS = 2_000_000_000
INTEGER_CHANNELS = frozenset({"gps_sats", "gps_fix"})


@dataclass(frozen=True)
class Channel:
    name: str
    unit: str
    minimum: float | None
    maximum: float | None
    period_s: float


def _load_channels() -> dict[str, Channel]:
    definitions = []
    if CHANNELS_PATH.exists():
        try:
            definitions = json.loads(CHANNELS_PATH.read_text(encoding="utf-8")).get("sensors", [])
        except Exception:
            definitions = []

    rates = CONFIG.get("sample_rates_hz", {})
    channels: dict[str, Channel] = {}

    for definition in definitions:
        name = definition["name"]
        unit = definition.get("unit", "")
        minimum = definition.get("min")
        maximum = definition.get("max")
        rate = rates.get(name, 1.0)
        period_s = 1.0 / rate if rate > 0 else 0.1
        channels[name] = Channel(name, unit, minimum, maximum, period_s)

    # Standard fallback channels if channels file was missing
    if not channels:
        default_names = [
            "wheel_fl", "wheel_fr", "wheel_rl", "wheel_rr", "accel_long", "accel_lat",
            "steer_torque", "brake_prs", "brake_prs_b", "steer_angle", "accel_pedal",
            "rpm", "speed", "gps_lat", "gps_lon", "gps_speed", "gps_heading", "gps_alt",
            "throttle", "engine_load", "maf", "ign_timing", "stft", "lambda", "lambda_cmd",
            "o2_current", "hv_soc", "coolant_temp", "oil_temp", "intake_temp", "batt_volt",
            "ltft", "gps_sats", "gps_pdop", "gps_fix", "baro", "ambient_temp", "fuel_l",
        ]
        for name in default_names:
            channels[name] = Channel(name, "", None, None, 0.1)

    return channels


CHANNELS = _load_channels()

# ---------------------------------------------------------------------------
# Physics & Simulation Constants
# ---------------------------------------------------------------------------

GRAVITY = 9.81
AIR_DENSITY = 1.2
WHEEL_POWER_REFERENCE_W = 75_000.0
METERS_PER_DEGREE_LAT = 111_320.0
STOICH_AFR = 14.7
PETROL_G_PER_L = 740.0
PWRG24_STARTUP_DIAGNOSTIC_S = 12.0
PWRG24_CITY_FUEL_L_PER_100KM = 20.0
PWRG24_CITY_SPEED_LIMIT_KPH = 55.0
PWRG24_LAPS = 8

SEED = 7
TRACK_MODE = "realistic"

CAR = {
    "mass_kg": 1450.0,
    "wheelbase_m": 2.64,
    "track_m": 1.53,
    "steering_ratio": 13.5,
    "max_accel_mps2": 3.2,
    "max_brake_mps2": 8.5,
    "drag_area": 0.63,
    "rolling_resistance": 0.013,
    "fuel_start_l": 42.0,
    "ambient_c": float(CONFIG.get("car", {}).get("ambient_c", 18.0)),
    "start_lat": 52.0611,
    "start_lon": 19.9361,
    "start_alt_m": 112.0,
    "start_heading_deg": 45.0,
}


def clamp(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


# ---------------------------------------------------------------------------
# Geometric Track Pieces & Plans
# ---------------------------------------------------------------------------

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
    is_arc: bool = True


def _end_pose(
    north: float,
    east: float,
    heading_deg: float,
    length_m: float,
    radius_m: float | None,
    turn: int,
    is_arc: bool = True,
) -> tuple[float, float, float]:
    """End of a straight or a circular arc in a local north/east frame."""
    if not is_arc or not radius_m:
        heading_rad = math.radians(heading_deg)
        return (
            north + length_m * math.cos(heading_rad),
            east + length_m * math.sin(heading_rad),
            heading_deg % 360.0,
        )
    curvature = turn / radius_m
    psi0 = math.radians(heading_deg)
    psi = psi0 - curvature * length_m
    return (
        north + (math.sin(psi0) - math.sin(psi)) / curvature,
        east + (math.cos(psi) - math.cos(psi0)) / curvature,
        (heading_deg - math.degrees(curvature * length_m)) % 360.0,
    )


def _fast_plan():
    """Short rounded rectangle — quick prediction tests (~30 s/lap)."""
    corner_r = 60.0
    corner_m = 0.5 * math.pi * corner_r
    long_m, short_m = 120.0, 50.0
    brake_long, brake_short = 80.0, 35.0
    straight_kph, short_kph, corner_kph = 150.0, 110.0, 70.0
    return [
        (long_m - brake_long, straight_kph, None, 0),
        (brake_long, corner_kph, None, 0),
        (corner_m, corner_kph, corner_r, 1),
        (short_m - brake_short, short_kph, None, 0),
        (brake_short, corner_kph, None, 0),
        (corner_m, corner_kph, corner_r, 1),
        (long_m - brake_long, straight_kph, None, 0),
        (brake_long, corner_kph, None, 0),
        (corner_m, corner_kph, corner_r, 1),
        (short_m - brake_short, short_kph, None, 0),
        (brake_short, corner_kph, None, 0),
        (corner_m, corner_kph, corner_r, 1),
    ]


def _realistic_plan():
    """Club/national-scale loop for a Corolla 2.0 Hybrid track day (~4.5 km)."""
    corners = 8
    angle_deg = 360.0 / corners
    radius_m = 42.0
    cruise_m = 420.0
    brake_m = 110.0
    cruise_kph = (155.0, 100.0, 148.0, 95.0, 152.0, 105.0, 140.0, 92.0)
    corner_kph = (68.0, 58.0, 78.0, 55.0, 72.0, 62.0, 75.0, 56.0)

    arc_m = math.radians(angle_deg) * radius_m
    plan = []
    for i in range(corners):
        plan.append((cruise_m, cruise_kph[i], None, 0))
        plan.append((brake_m, corner_kph[i], None, 0))
        plan.append((arc_m, corner_kph[i], radius_m, 1))
    return plan


SYNTHETIC_PLANS = {
    "fast": _fast_plan,
    "realistic": _realistic_plan,
}


def build_pieces(start_heading_deg: float, track_mode: str) -> tuple[tuple[Piece, ...], float]:
    """Build piece geometry for synthetic closed tracks."""
    plan = SYNTHETIC_PLANS[track_mode]()
    north = 0.0
    east = 0.0
    heading = start_heading_deg % 360.0
    cursor_m = 0.0
    pieces: list[Piece] = []
    for length_m, target_kph, radius_m, turn in plan:
        pieces.append(
            Piece(
                segment=Segment(target_kph, radius_m, turn),
                length_m=length_m,
                heading0_deg=heading,
                north0_m=north,
                east0_m=east,
                start_m=cursor_m,
                is_arc=True,
            )
        )
        north, east, heading = _end_pose(north, east, heading, length_m, radius_m, turn, is_arc=True)
        cursor_m += length_m

    heading_error_deg = (heading - start_heading_deg) % 360.0
    if heading_error_deg > 180.0:
        heading_error_deg -= 360.0
    miss_m = math.hypot(north, east)
    if abs(heading_error_deg) > 1e-6 or miss_m > 1e-6:
        raise RuntimeError(
            f"centerline does not close: miss {miss_m} m, heading error {heading_error_deg} deg"
        )
    return tuple(pieces), cursor_m


def _pwr_coordinates_with_straight_start(coords: Sequence[Sequence[float]]) -> list[list[float]]:
    """Move PWR lap start off the bridge turnaround onto the nearby straight."""
    points = [[float(value) for value in coordinate[:2]] for coordinate in coords]
    if len(points) > 2 and points[0] == points[-1]:
        points.pop()
    # PWR point 10 is on a straight; point 0 is the tight bridge turnaround.
    start_index = 10
    if len(points) <= start_index:
        raise ValueError("PWR track is too short to place its start on the straight")
    rotated = points[start_index:] + points[:start_index]
    return rotated + [rotated[0]]


# Signalized crossings on the PWR loop, mapped to nearby GeoJSON vertices.
# At night, Wrocław commonly switches low-demand signals to flashing amber;
# only the main Plac Grunwaldzki junction is modeled as a likely full-color stop.
PWR_NIGHT_SIGNALS = (
    # rotated-geometry vertex, place, chance of arriving on red, wait range [s]
    (40, "Grunwaldzka / Wybrzeże Pasteura / Most Szczytnicki", 0.25, 5.0, 10.0),
    (154, "Plac Grunwaldzki / Benedykta Polaka / Wyspiańskiego", 0.35, 5.0, 10.0),
    (2, "sygnalizowane przejście przy przystanku na Wyspiańskiego", 0.06, 5.0, 10.0),
)

# User-defined city loop around the PWr campus building. Input was supplied as
# latitude/longitude pairs and is stored here as GeoJSON longitude/latitude.
PWRG24_COORDS = [
    [17.062091339347937, 51.10944332026084],
    [17.061654964640024, 51.108945226219845],
    [17.06107702277895, 51.10717600870931],
    [17.06385426624518, 51.10710616063621],
    [17.06463297614862, 51.10803871640787],
    [17.06167008850054, 51.10893335679664],
]


def _pwrg24_trip_route(
    coords: Sequence[Sequence[float]],
) -> tuple[list[list[float]], list[float], float]:
    """Build the repeated building loop with start/finish at its first junction."""
    if len(coords) != 6:
        raise ValueError("PWRG24 route expects the six supplied coordinates")
    _building_start, join, south_west, south_east, north_east, near_join = (
        [float(value) for value in point[:2]] for point in coords
    )
    # The supplied second and sixth points differ by under 2 m and mark the same
    # loop join; use one point so the car does not execute a spurious micro-turn.
    if math.hypot(
        (near_join[0] - join[0]) * METERS_PER_DEGREE_LAT * math.cos(math.radians(join[1])),
        (near_join[1] - join[1]) * METERS_PER_DEGREE_LAT,
    ) > 3.0:
        raise ValueError("PWRG24 loop join points are no longer adjacent")

    # Follow the bend on Norwida visible in the supplied map instead of drawing
    # one diagonal through the campus blocks between the two southwest corners.
    norwida_bend = [17.06122, 51.10808]
    route = [join]
    lap_end_indices = []
    for _ in range(PWRG24_LAPS):
        route.extend((norwida_bend, south_west, south_east, north_east, join))
        lap_end_indices.append(len(route) - 1)

    distances = _route_vertex_distances(route)
    lap_boundaries = [distances[index] for index in lap_end_indices]
    loop_length_m = distances[lap_end_indices[0]]
    # Last lap is counted when the car has returned to the start/finish point.
    lap_boundaries[-1] = distances[-1]
    return route, lap_boundaries, loop_length_m


def _route_vertex_distances(coords: Sequence[Sequence[float]]) -> list[float]:
    # Match build_pieces_from_coordinates' local equirectangular projection so
    # lap boundaries and signal stations use the same metre scale as the vehicle.
    origin_lat = math.radians(float(coords[0][1]))
    meters_per_degree_lon = METERS_PER_DEGREE_LAT * math.cos(origin_lat)
    distances = [0.0]
    for (lon1, lat1), (lon2, lat2) in zip(coords, coords[1:]):
        north_m = (lat2 - lat1) * METERS_PER_DEGREE_LAT
        east_m = (lon2 - lon1) * meters_per_degree_lon
        distances.append(distances[-1] + math.hypot(north_m, east_m))
    return distances


def _piece_at(pieces: Sequence[Piece], distance_m: float, perimeter_m: float) -> tuple[Piece, float]:
    along_m = distance_m % perimeter_m
    for piece in pieces:
        if along_m < piece.start_m + piece.length_m or piece is pieces[-1]:
            return piece, along_m - piece.start_m
    return pieces[-1], pieces[-1].length_m


def pose_at(pieces: Sequence[Piece], distance_m: float, perimeter_m: float) -> tuple[float, float, float]:
    piece, along_m = _piece_at(pieces, distance_m, perimeter_m)
    return _end_pose(
        piece.north0_m,
        piece.east0_m,
        piece.heading0_deg,
        along_m,
        piece.segment.radius_m,
        piece.segment.turn,
        is_arc=piece.is_arc,
    )


# ---------------------------------------------------------------------------
# Closed Track Simulator Model
# ---------------------------------------------------------------------------

class ClosedTrack:
    def __init__(
        self,
        seed: int = SEED,
        track_mode: str = TRACK_MODE,
        no_anomaly: bool = False,
        one_anomaly: bool = False,
    ):
        self.car = dict(CAR)
        self.track_mode = track_mode
        self.lap_completion_distances: list[float] | None = None
        self.lap_length_m = 0.0
        self.lap_join_location: tuple[float, float] | None = None
        self.no_anomaly = no_anomaly
        self.one_anomaly = one_anomaly
        if no_anomaly or one_anomaly:
            # Cap accel/decel so 1-second speed delta stays <= 7.2 km/h/s (< 10 km/h
            # VEHICLE-TO-GPS-SPEED-DIFF and < 20% POSSIBLE_WHEEL_LOCKUP slip across
            # 1s aggregator boundaries) while brake_prs still reaches 100% for BrakeFadePred.
            self.car["max_accel_mps2"] = 2.0
            self.car["max_brake_mps2"] = 1.8
        if track_mode in {"pwr", "pwrg24"}:
            # Calm city-loop response, regardless of anomaly mode.
            self.car["max_accel_mps2"] = 1.5
            if not (no_anomaly or one_anomaly):
                self.car["max_brake_mps2"] = 3.0
        if track_mode == "pwrg24":
            # Keep high-speed city braking long enough for 500 ms telemetry
            # windows to capture pressure before speed crosses below 50 km/h.
            self.car["max_brake_mps2"] = 1.0
        self.rng = random.Random(seed)
        pace_rng = random.Random(seed ^ 0x50575247)
        self.pwrg24_lap_pace = [
            clamp(pace_rng.gauss(1.0, 0.018), 0.965, 1.035)
            for _ in range(PWRG24_LAPS)
        ]

        # 1. GeoJSON F1 Track or custom GeoJSON file
        if track_mode in AVAILABLE_F1_TRACKS or track_mode == "pwrg24" or track_mode.endswith(".geojson") or Path(track_mode).exists():
            coords = get_track_coordinates(track_mode) if track_mode != "pwrg24" else PWRG24_COORDS
            if track_mode == "pwr":
                coords = _pwr_coordinates_with_straight_start(coords)
            elif track_mode == "pwrg24":
                coords, self.lap_completion_distances, self.lap_length_m = _pwrg24_trip_route(coords)
                self.lap_join_location = (coords[0][1], coords[0][0])
            if track_mode in {"pwr", "pwrg24"}:
                raw_pieces, self.perimeter_m, start_lat, start_lon = build_pieces_from_coordinates(
                    coords,
                    max_speed_kph=(
                        PWRG24_CITY_SPEED_LIMIT_KPH if track_mode == "pwrg24" else 52.0
                    ),
                    max_lat_accel=3.5,
                )
            else:
                raw_pieces, self.perimeter_m, start_lat, start_lon = build_pieces_from_coordinates(coords)
            if self.lap_completion_distances:
                # The route-distance helper and GPS projection differ by tiny
                # floating-point rounding; the final stop boundary must equal
                # the exact distance cap used by step().
                self.lap_completion_distances[-1] = self.perimeter_m
            # Re-wrap pieces with is_arc=False so pose strictly stays on the real centerline
            self.pieces = tuple(
                Piece(
                    segment=p.segment,
                    length_m=p.length_m,
                    heading0_deg=p.heading0_deg,
                    north0_m=p.north0_m,
                    east0_m=p.east0_m,
                    start_m=p.start_m,
                    is_arc=False,
                )
                for p in raw_pieces
            )
            self.car["start_lat"] = start_lat
            self.car["start_lon"] = start_lon
            self.car["start_heading_deg"] = self.pieces[0].heading0_deg
        # 2. Synthetic closed track (fast or realistic)
        elif track_mode in SYNTHETIC_PLANS:
            self.pieces, self.perimeter_m = build_pieces(self.car["start_heading_deg"], track_mode)
        else:
            options = sorted(list(SYNTHETIC_PLANS.keys()) + list(AVAILABLE_F1_TRACKS.keys()))
            raise ValueError(f"Unknown track mode '{track_mode}'. Choose from: {options}")

        if self.lap_length_m <= 0.0:
            self.lap_length_m = self.perimeter_m

        # A GPS polyline has sharp vertices. For PWRG24, use the actual heading
        # change at each vertex to set urban corner speeds instead of spreading
        # a smoothed curvature estimate over an entire street-length segment.
        self.pwrg24_corner_targets: list[tuple[float, float]] = []
        if track_mode == "pwrg24":
            for previous, current in zip(self.pieces, self.pieces[1:]):
                heading_change = (
                    (current.heading0_deg - previous.heading0_deg + 180.0) % 360.0
                ) - 180.0
                turn_degrees = abs(heading_change)
                if turn_degrees >= 75.0:
                    corner_speed_kph = 30.0
                elif turn_degrees >= 45.0:
                    corner_speed_kph = 36.0
                elif turn_degrees >= 25.0:
                    corner_speed_kph = 42.0
                else:
                    continue
                self.pwrg24_corner_targets.append((current.start_m, corner_speed_kph))

        self.corner_count = sum(1 for p in self.pieces if p.segment.radius_m is not None)
        self.speed_mps = 0.0
        self.steering_wheel_angle_deg = 0.0
        self.heading_deg = self.car["start_heading_deg"]
        self.latitude = self.car["start_lat"]
        self.longitude = self.car["start_lon"]
        self.distance_m = 0.0
        # Monza telemetry starts from a warmed-up race car, avoiding cold-engine
        # warnings during the opening acceleration onto the circuit. PWRG24 is
        # intentionally excluded so its short cold-start diagnostic can fire.
        warm_start = track_mode == "monza" or (
            track_mode != "pwrg24" and (no_anomaly or one_anomaly)
        )
        cold_start_temp = self.car["ambient_c"] if track_mode == "pwrg24" else None
        self.coolant_c = 82.0 if warm_start else (cold_start_temp if cold_start_temp is not None else 42.0)
        self.oil_c = 78.0 if warm_start else (cold_start_temp if cold_start_temp is not None else 40.0)
        self.hv_soc = 62.0
        self.fuel_l = self.car["fuel_start_l"]
        self.long_term_trim = 1.5
        self.brake_pressure = 0.0
        # Lap counter for tyre/brake wear degradation scaling.
        self._lap_num = 0
        self._last_lap_dist = 0.0
        self._night_signal_events: list[dict[str, float | str | bool]] = []
        if track_mode == "pwr":
            vertex_distances = _route_vertex_distances(coords)
            for lap_index in range(3):
                for vertex, name, red_chance, wait_min_s, wait_max_s in PWR_NIGHT_SIGNALS:
                    if vertex >= len(vertex_distances) - 1:
                        continue
                    if self.rng.random() < red_chance:
                        self._night_signal_events.append({
                            "distance_m": lap_index * self.perimeter_m + vertex_distances[vertex],
                            "name": name,
                            "wait_s": self.rng.uniform(wait_min_s, wait_max_s),
                            "waiting": False,
                            "done": False,
                        })
        self._night_signal_events.sort(key=lambda event: float(event["distance_m"]))

    def _noise(self, scale: float) -> float:
        return self.rng.uniform(-scale, scale)

    def _pwrg24_corner_speed_target(self) -> float:
        """Brake for an upcoming street turn, holding its speed through the vertex."""
        target_kph = math.inf
        decel_mps2 = max(0.5, self.car["max_brake_mps2"])
        for corner_distance_m, corner_speed_kph in self.pwrg24_corner_targets:
            distance_m = corner_distance_m - self.distance_m
            if -8.0 <= distance_m <= 220.0:
                safe_speed_mps = math.sqrt(
                    (corner_speed_kph / 3.6) ** 2
                    + 2.0 * decel_mps2 * max(0.0, distance_m)
                )
                target_kph = min(target_kph, safe_speed_mps * 3.6)
        return target_kph

    def _pwrg24_steering_target(self, speed_mps: float) -> float:
        """Pure-pursuit steering keeps the wheel centered on straight road sections."""
        lookahead_m = max(8.0, speed_mps * 0.9)
        north_m, east_m, heading_deg = pose_at(
            self.pieces, self.distance_m, self.perimeter_m
        )
        target_north_m, target_east_m, _ = pose_at(
            self.pieces, self.distance_m + lookahead_m, self.perimeter_m
        )
        target_heading = math.atan2(
            target_east_m - east_m, target_north_m - north_m
        )
        heading_error = target_heading - math.radians(heading_deg)
        heading_error = (heading_error + math.pi) % (2.0 * math.pi) - math.pi
        road_wheel_angle = math.atan2(
            2.0 * self.car["wheelbase_m"] * math.sin(heading_error),
            lookahead_m,
        )
        # Positive telemetry angle means left; compass heading increases right.
        return clamp(
            -math.degrees(road_wheel_angle) * self.car["steering_ratio"],
            -220.0,
            220.0,
        )

    def step(self, elapsed_s: float, dt: float) -> dict[str, float]:
        car = self.car
        piece = _piece_at(self.pieces, self.distance_m, self.perimeter_m)[0]
        segment = piece.segment
        distance_before_m = self.distance_m

        signal_event = next(
            (event for event in self._night_signal_events if not event["done"]),
            None,
        )
        signal_hold = False
        signal_target_kph = math.inf
        signal_distance_m = float(signal_event["distance_m"]) if signal_event else math.inf
        distance_to_signal_m = signal_distance_m - self.distance_m
        if signal_event and signal_event["waiting"]:
            remaining_wait_s = max(0.0, float(signal_event["wait_s"]) - dt)
            signal_event["wait_s"] = remaining_wait_s
            self.speed_mps = 0.0
            if remaining_wait_s > 0.0:
                signal_hold = True
            else:
                signal_event["done"] = True
                signal_event = None
        elif signal_event:
            # Brake smoothly toward the stop line rather than teleporting the car
            # to zero speed when it reaches the signal.
            stop_speed_mps = math.sqrt(
                2.0 * car["max_brake_mps2"] * max(0.0, distance_to_signal_m - 0.8)
            )
            signal_target_kph = stop_speed_mps * 3.6

        turn_target_kph = (
            self._pwrg24_corner_speed_target()
            if self.track_mode == "pwrg24"
            else math.inf
        )
        # A gentle driver-speed fluctuation around the city cruise speed. The
        # hard urban speed cap is preserved; sharper corners still use the lower
        # braking target calculated above.
        street_target_kph = (
            min(
                PWRG24_CITY_SPEED_LIMIT_KPH,
                (
                    51.0
                    + 3.0 * math.sin(elapsed_s / 0.5)
                    + 0.5 * math.sin(elapsed_s / 3.5)
                )
                * self.pwrg24_lap_pace[min(self._lap_num, PWRG24_LAPS - 1)],
            )
            if self.track_mode == "pwrg24"
            else math.inf
        )
        target_kph = min(
            segment.target_kph,
            signal_target_kph,
            turn_target_kph,
            street_target_kph,
        )
        speed_error = target_kph / 3.6 - self.speed_mps
        if speed_error >= 0.0:
            accel_response_s = 0.45 if self.track_mode == "pwrg24" else 0.9
            demand_mps2 = min(speed_error / accel_response_s, car["max_accel_mps2"])
        else:
            brake_response_s = 0.7 if self.track_mode == "pwrg24" else 0.6
            demand_mps2 = max(speed_error / brake_response_s, -car["max_brake_mps2"])
        if signal_hold:
            demand_mps2 = 0.0
        coast_decel_mps2 = 0.0
        if self.track_mode == "pwrg24" and self.speed_mps > 0.0:
            coast_drag_n = (
                0.5 * AIR_DENSITY * car["drag_area"] * self.speed_mps**2
                + car["rolling_resistance"] * car["mass_kg"] * GRAVITY
            )
            # Add engine braking to road drag so a released gas pedal produces
            # a clear city-speed drop, even when the cruise controller error is small.
            coast_decel_mps2 = max(coast_drag_n / car["mass_kg"] * 1.7, 0.6)
            if demand_mps2 < 0.0:
                # With the gas released, drag and rolling resistance still slow
                # the car. A zero gas reading must not leave speed frozen.
                demand_mps2 = min(demand_mps2, -coast_decel_mps2)
        self.speed_mps = max(0.0, self.speed_mps + demand_mps2 * dt)

        if signal_event and not signal_event["waiting"]:
            distance_to_signal_m = signal_distance_m - self.distance_m
            if distance_to_signal_m <= 0.8 and self.speed_mps <= 0.25:
                self.distance_m = signal_distance_m
                self.speed_mps = 0.0
                signal_event["waiting"] = True
                signal_hold = True
                print(
                    f"Night signal stop at {signal_event['name']}: "
                    f"{float(signal_event['wait_s']):.0f} s",
                    flush=True,
                )

        speed_mps = self.speed_mps
        speed_kph = speed_mps * 3.6
        drag_n = 0.5 * AIR_DENSITY * car["drag_area"] * speed_mps**2
        rolling_n = car["rolling_resistance"] * car["mass_kg"] * GRAVITY
        road_load_n = drag_n + rolling_n if speed_mps > 0.0 else 0.0
        drive_force_n = (
            car["mass_kg"] * demand_mps2 + road_load_n
            if demand_mps2 >= 0.0 else 0.0
        )
        drive_force_n = max(0.0, drive_force_n)
        wheel_power_w = drive_force_n * speed_mps
        power_fraction = min(1.0, wheel_power_w / WHEEL_POWER_REFERENCE_W)

        startup_diagnostic = (
            self.track_mode == "pwrg24"
            and elapsed_s < PWRG24_STARTUP_DIAGNOSTIC_S
        )
        electric_only = (
            wheel_power_w < 9_000.0
            and speed_kph < 70.0
            and self.hv_soc > 35.0
            and not startup_diagnostic
        )
        if electric_only:
            rpm = 0.0
            engine_load = 0.0
        else:
            if startup_diagnostic:
                # Deliberate cold-start diagnostic to exercise COLD_OIL_AT_HIGH_RPM.
                rpm = 4_200.0 + self._noise(25.0)
                engine_load = max(55.0, clamp(15.0 + power_fraction * 85.0, 0.0, 100.0))
            elif self.track_mode in {"pwr", "pwrg24"}:
                rpm = min(3_000.0, 1_000.0 + power_fraction * 1_950.0 + self._noise(10.0))
                engine_load = clamp(8.0 + power_fraction * 92.0, 8.0, 100.0)
            else:
                rpm = 1150.0 + power_fraction * 4_050.0 + self._noise(25.0)
                engine_load = clamp(8.0 + power_fraction * 92.0, 8.0, 100.0)
        load_fraction = engine_load / 100.0

        # Pedal reflects the force needed to accelerate and overcome road load.
        # At steady speed acceleration is near zero, but drag/rolling still require gas.
        pedal_reference_accel = (
            CAR["max_accel_mps2"]
            if self.track_mode == "pwrg24"
            else car["max_accel_mps2"]
        )
        accel_pedal = clamp(
            drive_force_n / (car["mass_kg"] * pedal_reference_accel) * 100.0,
            0.0,
            100.0,
        )
        brake_pressure_reference = (
            1.5 if self.track_mode == "pwrg24" else car["max_brake_mps2"]
        )
        # On PWRG24, negative driver demand represents an intentional urban
        # speed reduction. Keep its brake-pedal signal aligned with that demand
        # so the 50 km/h straight-line samples survive the 500 ms median window.
        braking_decel_mps2 = max(
            0.0,
            -demand_mps2
            if self.track_mode == "pwrg24"
            else -demand_mps2 - coast_decel_mps2,
        )
        brake_pressure_target = clamp(
            braking_decel_mps2 / brake_pressure_reference * 100.0,
            0.0,
            100.0,
        )
        if self.track_mode == "pwrg24":
            # Keep the city pedal channels tied to the same acceleration request;
            # a delayed brake tail must not overlap a rising throttle reading.
            self.brake_pressure = brake_pressure_target
            brake_pressure = self.brake_pressure
        elif self.no_anomaly or self.one_anomaly:
            # Slew-limit brake pressure (50 %/s) so batch/window jitter between
            # brake_prs and brake_prs_b stays well under BRAKE_PRESSURE_SENSOR_DIFF
            # BLACK threshold (30 %), while letting Monaco short braking zones
            # still push brake_prs above 20 % (required by BrakeFadePred.fill()).
            max_brake_delta = 50.0 * dt
            self.brake_pressure += clamp(
                brake_pressure_target - self.brake_pressure,
                -max_brake_delta,
                max_brake_delta,
            )
            brake_pressure = self.brake_pressure
        else:
            brake_pressure = brake_pressure_target
            self.brake_pressure = brake_pressure
        # Accelerator follows positive drive demand only; never leave a fake
        # throttle offset while coasting or braking.
        # Accelerator position remains visible while the hybrid is driving in EV mode.
        throttle_target = (
            0.0
            if self.track_mode == "pwrg24" and rpm == 0.0
            else accel_pedal * 0.92
        )

        if self.track_mode == "pwrg24":
            steer_angle = self._pwrg24_steering_target(speed_mps)
            road_wheel_rad = math.radians(steer_angle / car["steering_ratio"])
            lateral_accel = clamp(
                speed_mps**2 * math.tan(road_wheel_rad) / car["wheelbase_m"],
                -3.5,
                3.5,
            )
        elif segment.radius_m:
            steering_radius_m = segment.radius_m
            steer_angle = clamp(
                math.degrees(math.atan(car["wheelbase_m"] / steering_radius_m))
                * car["steering_ratio"]
                * segment.turn,
                -450.0,
                450.0,
            )
            lateral_accel = clamp(
                speed_mps**2 / segment.radius_m * segment.turn,
                -14.0,
                14.0,
            )
        else:
            steer_angle = 0.0
            lateral_accel = self._noise(0.15)

        # A small actuator response smooths point-to-point polyline noise while
        # preserving the geometric left/right steering sign.
        steering_response_s = 0.6 if self.track_mode == "pwrg24" else 0.16
        steering_alpha = min(1.0, dt / steering_response_s)
        self.steering_wheel_angle_deg += (
            steer_angle - self.steering_wheel_angle_deg
        ) * steering_alpha
        steer_angle = self.steering_wheel_angle_deg

        half_track_m = car["track_m"] / 2.0
        if self.track_mode == "pwrg24" and abs(lateral_accel) > 0.05:
            turn_radius_m = max(3.0, speed_mps**2 / abs(lateral_accel))
            outer_kph = speed_kph * (1.0 + half_track_m / turn_radius_m)
            inner_kph = speed_kph * (1.0 - half_track_m / turn_radius_m)
        elif self.track_mode == "pwrg24":
            outer_kph = inner_kph = speed_kph
        elif segment.radius_m:
            outer_kph = speed_kph * (1.0 + half_track_m / segment.radius_m)
            inner_kph = speed_kph * (1.0 - half_track_m / segment.radius_m)
        else:
            outer_kph = inner_kph = speed_kph
        turn_left = (
            lateral_accel >= 0.0
            if self.track_mode == "pwrg24"
            else segment.turn >= 0
        )
        if turn_left:
            right_kph, left_kph = outer_kph, inner_kph
        else:
            right_kph, left_kph = inner_kph, outer_kph
        # Front-slip offset is suppressed in anomaly-free modes: even a 0.6% slip
        # on the front axle vs rear produces >20% apparent slip ratio when the
        # reference speed (max wheel) is used, triggering POSSIBLE_WHEEL_LOCKUP.
        _allow_slip = not (self.no_anomaly or self.one_anomaly)
        front_slip = 1.0 + (0.006 if demand_mps2 > 0.5 and _allow_slip else 0.0)

        self.coolant_c += ((88.0 + 9.0 * load_fraction) - self.coolant_c) * dt / 45.0
        self.oil_c += ((95.0 + 22.0 * load_fraction) - self.oil_c) * dt / 90.0
        # Estimate battery energy flow from traction/regen power instead of fixed
        # percentage-per-second rates. City braking now returns visible, bounded HV
        # charge, while coasting does not drain the pack at an arbitrary rate.
        # Use the hybrid pack's effective city-driving window in PWRG24 so
        # short laps produce a visible state-of-charge response.
        hv_capacity_wh = 350.0 if self.track_mode == "pwrg24" else 1_300.0
        if braking_decel_mps2 > 0.2 and speed_mps > 0.0:
            braking_power_w = car["mass_kg"] * braking_decel_mps2 * speed_mps
            regen_fraction = 0.12 if self.track_mode == "pwrg24" else 0.65
            regen_limit_w = 6_000.0 if self.track_mode == "pwrg24" else 20_000.0
            recovered_power_w = min(braking_power_w * regen_fraction, regen_limit_w)
            self.hv_soc += recovered_power_w * dt / (hv_capacity_wh * 36.0)
        elif electric_only and wheel_power_w > 0.0:
            battery_efficiency = 0.72 if self.track_mode == "pwrg24" else 0.90
            battery_draw_w = wheel_power_w / battery_efficiency
            self.hv_soc -= battery_draw_w * dt / (hv_capacity_wh * 36.0)
        elif self.track_mode in {"pwr", "pwrg24"} and rpm > 0.0 and wheel_power_w < 25_000.0 and self.hv_soc < 70.0:
            # The hybrid also tops up the traction battery from the engine at
            # low load when regenerative braking is unavailable.
            self.hv_soc += 1_500.0 * dt / (hv_capacity_wh * 36.0)
        elif wheel_power_w > 45_000.0:
            self.hv_soc -= min(wheel_power_w * 0.08, 8_000.0) * dt / (hv_capacity_wh * 36.0)
        keep_nominal = self.no_anomaly
        min_hv_soc = (40.0 if self.track_mode == "pwrg24" else 45.0) if keep_nominal else 22.0
        self.hv_soc = clamp(self.hv_soc, min_hv_soc, 80.0)

        air_mass_flow = 0.0 if rpm == 0.0 else (rpm / 1000.0) * load_fraction * 18.0 + 2.0
        min_fuel_l = 15.0 if keep_nominal else 0.0
        # The base MAF model undercounts hybrid fuel use on short laps because it
        # treats many low-load/engine-off samples as near-zero consumption. Apply
        # track-specific calibration: PWR's 2.06 km loop targets ~1.0 L/lap after
        # the launch lap; Monaco retains its separately calibrated 3.05 scale.
        fuel_burn_scale = {"pwr": 4.2, "monaco": 3.05}.get(self.track_mode, 1.0)
        if self.track_mode != "pwrg24":
            self.fuel_l = max(
                min_fuel_l,
                self.fuel_l
                - (air_mass_flow * fuel_burn_scale) / STOICH_AFR / PETROL_G_PER_L * dt,
            )
        commanded_lambda = 1.0 if rpm == 0.0 else (0.88 if load_fraction > 0.85 else 1.0)
        short_term_trim = 2.5 * math.sin(elapsed_s * 1.7) + self._noise(0.8)
        self.long_term_trim += (1.8 - self.long_term_trim) * dt / 60.0
        measured_lambda = commanded_lambda + 0.012 * math.sin(elapsed_s * 6.0) + self._noise(0.004)

        if not signal_hold:
            next_distance_m = self.distance_m + speed_mps * dt
            if signal_event is None:
                self.distance_m = next_distance_m
            elif signal_event["waiting"]:
                self.distance_m = signal_distance_m
            else:
                self.distance_m = min(next_distance_m, signal_distance_m)
            if self.track_mode == "pwrg24":
                self.distance_m = min(self.distance_m, self.perimeter_m)

        if self.track_mode == "pwrg24":
            travelled_m = max(0.0, self.distance_m - distance_before_m)
            self.fuel_l = max(
                min_fuel_l,
                self.fuel_l
                - travelled_m * PWRG24_CITY_FUEL_L_PER_100KM / 100_000.0,
            )

        # Update lap counter (used for wear degradation scaling below).
        if self.lap_completion_distances:
            new_lap_num = sum(self.distance_m >= boundary for boundary in self.lap_completion_distances)
        else:
            new_lap_num = int(self.distance_m / self.perimeter_m)
        if new_lap_num != self._lap_num:
            self._lap_num = new_lap_num

        north_m, east_m, heading_deg = pose_at(self.pieces, self.distance_m, self.perimeter_m)
        self.heading_deg = heading_deg
        origin_lat = car["start_lat"]
        origin_lon = car["start_lon"]
        self.latitude = origin_lat + north_m / METERS_PER_DEGREE_LAT
        self.longitude = origin_lon + east_m / (
            METERS_PER_DEGREE_LAT * math.cos(math.radians(origin_lat))
        )
        phase = (self.distance_m % self.perimeter_m) / self.perimeter_m
        altitude_m = car["start_alt_m"] + 8.0 * math.sin(2.0 * math.pi * phase)
        ambient_c = car["ambient_c"] + 0.6 * math.sin(elapsed_s / 120.0)

        # Keep the three-lap predictor baseline fresh, then apply visible but
        # gradual Monaco degradation so forecasts trend down from lap 6 onward.
        _wear_laps = max(0, self._lap_num - 2)
        brake_wear_rate = 0.025 if self.track_mode == "monaco" else 0.045
        brake_wear_scale = max(0.45, 1.0 - _wear_laps * brake_wear_rate)
        if self.track_mode == "monaco":
            lat_wear_scale = 1.0 - min(_wear_laps, 2) * 0.08 - min(max(0, _wear_laps - 2), 1) * 0.05
        else:
            lat_wear_scale = max(0.35, 1.0 - _wear_laps * 0.045)
        if self.no_anomaly:
            # The main development feed is nominal: don't simulate tyre-grip or
            # brake-performance degradation when the user explicitly disables faults.
            brake_wear_scale = 1.0
            lat_wear_scale = 1.0

        return {
            "steer_angle": steer_angle,
            "steer_torque": lateral_accel * 28.0 + self._noise(4.0),
            "brake_prs": brake_pressure,
            "brake_prs_b": brake_pressure if self.no_anomaly else (brake_pressure * 0.98 + self._noise(0.4)),
            "wheel_fl": left_kph * front_slip,
            "wheel_fr": right_kph * front_slip,
            "wheel_rl": left_kph,
            "wheel_rr": right_kph,
            # Monaco grip drops faster than brake performance so the learned
            # tyre forecast reflects cornering wear from lap 6 onward.
            "accel_long": (
                demand_mps2
                if self.track_mode == "pwrg24"
                else demand_mps2 + self._noise(0.12)
            ) * brake_wear_scale,
            "accel_lat": (lateral_accel + self._noise(0.1)) * lat_wear_scale,
            "accel_pedal": accel_pedal,
            "speed": speed_kph,
            "rpm": rpm,
            "hv_soc": self.hv_soc,
            "coolant_temp": self.coolant_c,
            "oil_temp": self.oil_c,
            "intake_temp": ambient_c + 6.0 + 12.0 * load_fraction * (1.0 - min(0.8, speed_kph / 160.0)),
            "throttle": throttle_target,
            "engine_load": engine_load,
            "maf": air_mass_flow,
            "ign_timing": 0.0 if rpm == 0.0 else 14.0 + (rpm - 1600.0) / 260.0 - load_fraction * 16.0,
            "stft": short_term_trim,
            "ltft": self.long_term_trim,
            "lambda_cmd": commanded_lambda,
            "lambda": measured_lambda,
            "o2_current": (measured_lambda - 1.0) * 9.0,
            "baro": 101.3 - altitude_m * 0.0118,
            "batt_volt": (13.6 if rpm == 0.0 else 14.25 - 0.25 * load_fraction) + self._noise(0.04),
            "ambient_temp": ambient_c,
            "fuel_l": self.fuel_l,
            "gps_lat": self.latitude,
            "gps_lon": self.longitude,
            "gps_speed": speed_kph if self.no_anomaly else (speed_kph + self._noise(0.3)),
            "gps_heading": self.heading_deg,
            "gps_alt": altitude_m,
            "gps_sats": 11.0 + 2.0 * math.sin(elapsed_s / 40.0),
            "gps_pdop": 1.05 + 0.25 * math.sin(elapsed_s / 25.0),
            "gps_fix": 3.0,
        }


# ---------------------------------------------------------------------------
# Self-Contained Kafka Producer & Serialization Helpers
# ---------------------------------------------------------------------------

_OAUTH_REQUIRED = (
    "client_id",
    "client_secret_env_var",
    "token_endpoint_url",
    "extension_audience",
    "broker",
)


def _tls_ca_location() -> str:
    """CA bundle for broker SSL and OIDC token HTTPS (librdkafka).

    Default probe prefers RHEL `/etc/pki/tls/certs/ca-bundle.crt`, which is missing
    on Debian/Ubuntu/WSL and yields: error adding trust anchors from file ... (-1).
    """
    candidates: list[str] = []
    for key in ("SSL_CERT_FILE", "REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE"):
        value = os.environ.get(key)
        if value:
            candidates.append(value)
    try:
        import certifi

        candidates.append(certifi.where())
    except Exception:
        pass
    candidates.extend(
        (
            "/etc/ssl/certs/ca-certificates.crt",  # Debian / Ubuntu / WSL
            "/etc/pki/tls/certs/ca-bundle.crt",  # RHEL / CentOS
            "/etc/ssl/cert.pem",
        )
    )
    for path in candidates:
        if path and os.path.isfile(path):
            return path
    raise RuntimeError(
        "No TLS CA bundle found for cloud Kafka/OIDC. Install ca-certificates "
        "or set SSL_CERT_FILE to a PEM file."
    )


def cloud_oauth_ready(oauth: dict | None = None) -> bool:
    """True when cloud ingest OAuth can be used (config + secret env present)."""
    oauth = oauth if oauth is not None else CONFIG.get("oauth")
    if not isinstance(oauth, dict):
        return False
    if any(not oauth.get(field) for field in _OAUTH_REQUIRED):
        return False
    return bool(os.environ.get(str(oauth["client_secret_env_var"])))


def resolve_publish_target(requested: str = "auto") -> str:
    """Pick cloud or local. auto → cloud when OAuth secret is available, else local."""
    requested = (requested or "auto").lower()
    if requested not in {"auto", "cloud", "local"}:
        raise ValueError(f"Unknown publish target '{requested}'. Use auto, cloud, or local.")
    if requested == "local":
        return "local"
    if requested == "cloud":
        if not cloud_oauth_ready():
            oauth = CONFIG.get("oauth") or {}
            secret_var = oauth.get("client_secret_env_var", "OKTA_CLIENT_SECRET")
            raise ValueError(
                "Cloud target requested but OAuth is not ready: "
                f"set {secret_var} and complete the oauth block in config.json."
            )
        return "cloud"
    return "cloud" if cloud_oauth_ready() else "local"


def build_producer_config(target: str | None = None) -> dict[str, object]:
    """Build Kafka producer config for cloud ingest or local broker.

    target: auto (default), cloud, or local. auto does not read oauth.enabled —
    presence of the client-secret env var decides cloud vs local.
    """
    chosen = resolve_publish_target(target or "auto")
    producer_config: dict[str, object] = {
        "bootstrap.servers": CONFIG.get("broker", "localhost:9092"),
        "linger.ms": 5,
        "batch.num.messages": 500,
        "queue.buffering.max.messages": 10000,
        "compression.type": "lz4",
    }

    if chosen == "cloud":
        oauth = CONFIG["oauth"]
        secret = os.environ[str(oauth["client_secret_env_var"])]
        ca_path = _tls_ca_location()
        producer_config.update({
            "bootstrap.servers": oauth["broker"],
            "security.protocol": "SASL_SSL",
            "sasl.mechanism": "OAUTHBEARER",
            "sasl.oauthbearer.method": "oidc",
            "sasl.oauthbearer.client.id": oauth["client_id"],
            "sasl.oauthbearer.client.secret": secret,
            "sasl.oauthbearer.token.endpoint.url": oauth["token_endpoint_url"],
            "sasl.oauthbearer.extensions": f"audience={oauth['extension_audience']}",
            # Broker TLS + Auth0 token HTTPS (do not use https.ca.location=probe on WSL).
            "ssl.ca.location": ca_path,
            "https.ca.location": ca_path,
        })

    return producer_config


def serialize_record(record: dict) -> bytes:
    if schemaless_writer is None or PARSED_SCHEMA is None:
        raise RuntimeError("fastavro is required to serialize records to Avro format")
    bytes_writer = io.BytesIO()
    schemaless_writer(bytes_writer, PARSED_SCHEMA, record)
    return bytes_writer.getvalue()


def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")


def finish_value(name: str, value: float) -> float:
    channel = CHANNELS.get(name)
    if channel and channel.minimum is not None and channel.maximum is not None:
        value = clamp(value, channel.minimum, channel.maximum)
    return float(round(value)) if name in INTEGER_CHANNELS else value


def _miss_m(lat: float, lon: float, start_lat: float, start_lon: float) -> float:
    north_m = (lat - start_lat) * METERS_PER_DEGREE_LAT
    east_m = (lon - start_lon) * METERS_PER_DEGREE_LAT * math.cos(math.radians(start_lat))
    return math.hypot(north_m, east_m)


# ---------------------------------------------------------------------------
# Kafka Publisher Loop
# ---------------------------------------------------------------------------


def _hybrid_battery_burst(
    sample: dict[str, float],
    *,
    lap: int,
    elapsed_s: float,
    lap7_start_s: float | None,
) -> tuple[str | None, int | None]:
    """Start a progressive hybrid battery fault on lap 7, stepping every 5 s.

    SoC remains at each fault level between one-second alert windows. The fault
    continues on later laps; before lap 6 the telemetry is left untouched.
    Returns (severity_label, burst_index) during an alert window, else (None, None).
    """
    if lap < 7:
        return None, None
    t = 0.0 if lap7_start_s is None else elapsed_s - lap7_start_s
    if t < 0.0:
        return None, None
    burst_index = int(t // 5.0)
    levels = ((35.0, "YELLOW"), (28.0, "RED"), (14.0, "BLACK"))
    soc, severity = levels[min(burst_index, len(levels) - 1)]
    sample["hv_soc"] = soc
    if (t % 5.0) >= 1.0:
        return None, None
    return severity, burst_index


def _ensure_nominal(
    sample: dict[str, float],
    *,
    preserve_hv_soc: bool = False,
    preserve_engine_warmup: bool = False,
) -> None:
    """Pin all rule-monitored telemetry values strictly inside GREEN bounds.

    Thresholds match the production rules in gs://chronoracer-artifacts/analysis/rules/:
      - 12V_BATTERY_VOLTAGE: batt_volt in [13.2, 14.5]
      - BRAKE_PRESSURE_SENSOR_DIFF: brake_prs_b == brake_prs in [0, 100]
      - COLD_OIL_AT_HIGH_RPM / ENGINE_OIL_TEMPERATURE: oil_temp in [75, 115]
      - ENGINE_COOLANT_TEMPERATURE: coolant_temp in [75, 100]
      - OIL_TO_COOLANT_TEMPERATURE_DIFF: |oil_temp - coolant_temp| <= 20 (< 25)
      - INTAKE_AIR_TEMPERATURE / INTAKE_TO_AMBIENT_TEMEPRATURE_DIFF:
        ambient_temp in [-10, 45], intake_temp in [5, 50] and <= ambient_temp + 15
      - LEAN_MIXTURE_UNDER_LOAD: lambda == lambda_cmd in [0.75, 1.25], rpm <= 7800
      - LOW_FUEL_LEVEL / POSSIBLE_FUEL_STARVATION:
        fuel_l in [20, 58] (> 15), accel_lat in [-11.5, 11.5] (within [-12, 12])
      - POSSIBLE_WHEEL_LOCKUP / VEHICLE-TO-GPS-SPEED-DIFF:
        speed, gps_speed, wheel_* all equal in [0, 215]
      - HYBRID_BATTERY_CHARGE_LEVEL: hv_soc in [45, 80] (> 38), except the
        one-anomaly fault path, which preserves its deliberate low SoC value.
    """
    if not preserve_engine_warmup:
        sample["coolant_temp"] = clamp(sample["coolant_temp"], 75.0, 100.0)
        sample["oil_temp"] = clamp(
            sample["oil_temp"],
            max(75.0, sample["coolant_temp"] - 15.0),
            min(115.0, sample["coolant_temp"] + 20.0),
        )
    sample["ambient_temp"] = clamp(sample["ambient_temp"], -10.0, 45.0)
    sample["intake_temp"] = clamp(
        sample["intake_temp"],
        max(5.0, sample["ambient_temp"]),
        min(50.0, sample["ambient_temp"] + 15.0),
    )
    sample["batt_volt"] = clamp(sample["batt_volt"], 13.2, 14.5)
    sample["brake_prs"] = clamp(sample["brake_prs"], 0.0, 100.0)
    sample["brake_prs_b"] = sample["brake_prs"]
    speed = clamp(sample["speed"], 0.0, 215.0)
    sample["speed"] = speed
    sample["gps_speed"] = speed
    sample["wheel_fl"] = speed
    sample["wheel_fr"] = speed
    sample["wheel_rl"] = speed
    sample["wheel_rr"] = speed
    sample["rpm"] = clamp(sample["rpm"], 0.0, 7800.0)
    sample["engine_load"] = clamp(sample["engine_load"], 0.0, 100.0)
    sample["lambda_cmd"] = clamp(sample["lambda_cmd"], 0.75, 1.25)
    sample["lambda"] = sample["lambda_cmd"]
    sample["accel_lat"] = clamp(sample["accel_lat"], -11.5, 11.5)
    sample["fuel_l"] = clamp(sample["fuel_l"], 20.0, 58.0)
    sample["hv_soc"] = clamp(sample["hv_soc"], 14.0 if preserve_hv_soc else 45.0, 80.0)


def publish(
    producer: Producer,
    model: ClosedTrack,
    bootstrap: str,
    target: str,
    *,
    no_anomaly: bool = False,
    one_anomaly: bool = False,
    max_laps: int | None = None,
):
    """Publish closed-track telemetry.

    Anomaly modes (mutually exclusive, CLI enforces this):
    no_anomaly  — suppress scripted anomalies; pwrg24 keeps its brief cold-start diagnostic.
      one_anomaly — only the escalating hybrid battery alert fires, starting on lap 7;
                    all scripted anomalies are disabled and telemetry is kept nominal
                    except for the deliberate hv_soc burst values.
      (neither)   — full scripted anomaly schedule from anomaly_feed.
    """
    from analysis.dev.anomaly_feed import VALUE_ANOMALIES, load_anomalies, publication_state

    suppress_all = no_anomaly or one_anomaly or model.no_anomaly
    anomalies = [] if suppress_all else load_anomalies()

    monza_warmup = model.track_mode == "monza"
    anomaly_time_offset_s: float | None = None
    if monza_warmup and anomalies:
        # Keep the Monza run mostly clean: only two illustrative faults remain,
        # and neither can fire until the car has completed its first lap.
        anomalies = [
            anomaly for anomaly in anomalies
            if anomaly.kind in {"drive_wheel_slip", "gps_fix_loss"}
        ]
    topic = CONFIG.get("sensor_topic", "data")
    tick_s = CONFIG.get("run", {}).get("tick_ms", 10) / 1000.0
    speed_factor = float(CONFIG.get("run", {}).get("speed_factor", 1.0))
    if speed_factor <= 0.0:
        raise ValueError("speed_factor must be greater than zero")
    window_ns = int(CONFIG.get("batch_window_ms", 500)) * 1_000_000
    if window_ns > MAX_DELTA_NS:
        raise ValueError("batch_window_ms must not exceed 2000, the delta cap on `data`")

    buffers: dict[str, list[tuple[int, float]]] = defaultdict(list)
    next_due_s = {name: 0.0 for name in CHANNELS}
    last_values: dict[str, float] = {}
    last_battery_log_s: float | None = None
    lap7_start_s: float | None = None
    elapsed_s = 0.0
    lap = 1
    messages = 0
    started_unix_ns = time.time_ns()
    started_monotonic = time.monotonic()

    def flush(sensor_id: str, buffer: list[tuple[int, float]]):
        base_ns = buffer[0][0]
        record = {
            "sensor_id": sensor_id,
            "timestamp": base_ns,
            "readings": [
                {"delta": timestamp_ns - base_ns, "value": value}
                for timestamp_ns, value in buffer
            ],
        }
        producer.produce(
            topic=topic,
            value=serialize_record(record),
            on_delivery=delivery_report,
            key=sensor_id,
        )

    def finish_with_stopped_car(sample: dict[str, float]) -> None:
        nonlocal messages
        stopped_sample = dict(sample)
        for name in (
            "wheel_fl", "wheel_fr", "wheel_rl", "wheel_rr", "accel_long", "accel_lat",
            "steer_torque", "brake_prs", "brake_prs_b", "steer_angle", "accel_pedal",
            "rpm", "speed", "gps_speed", "throttle", "engine_load", "maf", "ign_timing",
        ):
            stopped_sample[name] = 0.0
        model.speed_mps = 0.0
        model.brake_pressure = 0.0
        model.steering_wheel_angle_deg = 0.0
        # Ensure the stop sample sorts after the final moving sample for sensors
        # whose regular sample was emitted on this same tick.
        timestamp_ns = started_unix_ns + int((elapsed_s + max(tick_s, 0.1)) * 1e9)
        for name in CHANNELS:
            buffers[name].append((timestamp_ns, finish_value(name, stopped_sample[name])))
            flush(name, buffers[name])
            messages += 1
            buffers[name].clear()
        producer.flush()
        print(
            f"Session complete: {max_laps} laps; final telemetry says vehicle stopped (0 km/h)",
            flush=True,
        )

    def lap_completed(sample: dict[str, float]) -> bool:
        nonlocal lap
        lap_boundaries = model.lap_completion_distances
        lap_end_m = lap_boundaries[lap - 1] if lap_boundaries else lap * model.perimeter_m
        if model.distance_m + 1e-6 < lap_end_m:
            return False
        closure_lat, closure_lon = model.car["start_lat"], model.car["start_lon"]
        if model.lap_join_location is not None and lap < (max_laps or 3):
            closure_lat, closure_lon = model.lap_join_location
        miss_m = _miss_m(model.latitude, model.longitude, closure_lat, closure_lon)
        print(
            f"Lap {lap} complete: {messages} messages published, closure gap: {miss_m:.2f} m, "
            f"fuel: {sample['fuel_l']:.2f} L, HV: {sample['hv_soc']:.1f}%",
            flush=True,
        )
        lap += 1
        if max_laps is not None and lap > max_laps:
            finish_with_stopped_car(sample)
            return True
        return False

    anomaly_label = " | no-anomaly" if no_anomaly else (" | one-anomaly" if one_anomaly else "")
    if model.track_mode == "pwrg24":
        print(
            f"PWRG24 startup diagnostic: cold engine + ~4,200 RPM for "
            f"{PWRG24_STARTUP_DIAGNOSTIC_S:.0f} seconds",
            flush=True,
        )
    print(
        f"Target: {target} | Publishing {topic} to {bootstrap} | "
        f"Track: '{model.track_mode}'{anomaly_label} | Speed: {speed_factor:g}x | "
        f"Lap length: {model.lap_length_m:.2f} m | "
        f"Speed limit: {max(piece.segment.target_kph for piece in model.pieces):.0f} km/h | "
        f"Corners: {model.corner_count} | Lap limit: {max_laps if max_laps is not None else 'continuous'} | "
        f"Start: ({model.car['start_lat']:.5f}, {model.car['start_lon']:.5f})",
        flush=True,
    )

    try:
        while True:
            sample = model.step(elapsed_s, tick_s)

            # Lap-7 tracker for one_anomaly burst timing
            if one_anomaly and lap == 7 and lap7_start_s is None:
                lap7_start_s = elapsed_s

            # Apply anomaly mode
            if no_anomaly or model.no_anomaly:
                _ensure_nominal(
                    sample,
                    preserve_engine_warmup=model.track_mode == "pwrg24",
                )
            elif one_anomaly:
                _ensure_nominal(
                    sample,
                    preserve_hv_soc=lap >= 7,
                    preserve_engine_warmup=model.track_mode == "pwrg24",
                )
                severity, burst_index = _hybrid_battery_burst(
                    sample, lap=lap, elapsed_s=elapsed_s, lap7_start_s=lap7_start_s,
                )
                if severity is not None and (
                    last_battery_log_s is None or elapsed_s - last_battery_log_s >= 5.0
                ):
                    print(
                        f"[Lap {lap}] Hybrid battery burst {burst_index} "
                        f"-> {severity} (hv_soc={sample['hv_soc']:.1f}%)",
                        flush=True,
                    )
                    last_battery_log_s = elapsed_s
            else:
                # Full anomaly schedule
                if monza_warmup and anomaly_time_offset_s is None and model.distance_m >= model.perimeter_m:
                    anomaly_time_offset_s = elapsed_s
                active = []
                for anomaly in anomalies:
                    anomaly_elapsed_s = elapsed_s
                    if monza_warmup:
                        if anomaly_time_offset_s is None:
                            continue
                        anomaly_elapsed_s -= anomaly_time_offset_s
                    progress = anomaly.progress(anomaly_elapsed_s)
                    if progress is not None:
                        active.append((anomaly, progress))
                for anomaly, progress in active:
                    handler = VALUE_ANOMALIES.get(anomaly.kind)
                    if handler is not None:
                        handler(sample, anomaly, progress)
                frozen, suppressed, uplink_down = publication_state(active)

                for name, channel in CHANNELS.items():
                    while next_due_s[name] <= elapsed_s + 1e-9:
                        timestamp_ns = started_unix_ns + int(next_due_s[name] * 1e9)
                        next_due_s[name] += channel.period_s
                        if uplink_down or name in suppressed:
                            continue
                        if name in frozen:
                            candidate = last_values.get(name, sample[name])
                        else:
                            candidate = sample[name]
                        value = finish_value(name, candidate)
                        last_values[name] = value
                        buffers[name].append((timestamp_ns, value))

                now_ns = started_unix_ns + int(elapsed_s * 1e9)
                for name, buffer in buffers.items():
                    if buffer and now_ns - buffer[0][0] >= window_ns:
                        flush(name, buffer)
                        messages += 1
                        buffer.clear()
                producer.poll(0)

                if lap_completed(sample):
                    return

                elapsed_s += tick_s
                sleep_time = started_monotonic + elapsed_s / speed_factor - time.monotonic()
                if sleep_time > 0:
                    time.sleep(sleep_time)
                continue  # skip the common lap/timing block below for full-anomaly path

            # Common lap-complete + sleep for no_anomaly / one_anomaly paths
            for name, channel in CHANNELS.items():
                while next_due_s[name] <= elapsed_s + 1e-9:
                    timestamp_ns = started_unix_ns + int(next_due_s[name] * 1e9)
                    next_due_s[name] += channel.period_s
                    value = finish_value(name, sample[name])
                    last_values[name] = value
                    buffers[name].append((timestamp_ns, value))

            now_ns = started_unix_ns + int(elapsed_s * 1e9)
            for name, buffer in buffers.items():
                if buffer and now_ns - buffer[0][0] >= window_ns:
                    flush(name, buffer)
                    messages += 1
                    buffer.clear()
            producer.poll(0)

            if lap_completed(sample):
                return

            elapsed_s += tick_s
            sleep_time = started_monotonic + elapsed_s / speed_factor - time.monotonic()
            if sleep_time > 0:
                time.sleep(sleep_time)

    except KeyboardInterrupt:
        for name, buffer in buffers.items():
            if buffer:
                flush(name, buffer)
                messages += 1
                buffer.clear()
        producer.flush()
        print(f"\nStopped after {messages} messages, {elapsed_s:.1f} s elapsed", flush=True)


# ---------------------------------------------------------------------------
# CLI Entry Point
# ---------------------------------------------------------------------------

def main():
    available_tracks = sorted(list(SYNTHETIC_PLANS.keys()) + list(AVAILABLE_F1_TRACKS.keys()))
    parser = argparse.ArgumentParser(description="Standalone Closed-Track Kafka sensor feed")
    track_args = parser.add_mutually_exclusive_group()
    track_args.add_argument(
        "--track",
        help=f"Layout: {available_tracks} or path to a custom .geojson LineString file. Default: {TRACK_MODE}",
    )
    track_args.add_argument(
        "--pwr",
        action="store_true",
        help="Use the PWR city loop (52 km/h cap, three night laps)",
    )
    track_args.add_argument(
        "--pwrg24",
        action="store_true",
        help="Use the PWRG24 campus-building loop (52 km/h cap, eight laps)",
    )
    track_args.add_argument(
        "--monza",
        action="store_true",
        help="Use the Monza F1 closed circuit",
    )
    track_args.add_argument(
        "--fast",
        action="store_true",
        help="Use the short rounded-rectangle test track (~30 s/lap)",
    )
    parser.add_argument(
        "--target",
        choices=("auto", "cloud", "local"),
        default="auto",
        help=(
            "Where to publish: auto (cloud when OKTA secret is set, else local), "
            "cloud (GCP public ingest), or local (config broker)."
        ),
    )
    anomaly_args = parser.add_mutually_exclusive_group()
    anomaly_args.add_argument(
        "--no-anomaly",
        action="store_true",
        help=(
            "Suppress scripted anomalies; pwrg24 still emits its 12-second cold-start RPM diagnostic"
        ),
    )
    anomaly_args.add_argument(
        "--one-anomaly",
        action="store_true",
        help=(
            "Only the hybrid battery fault fires after startup; on pwrg24 the cold-start RPM diagnostic remains"
        ),
    )
    args = parser.parse_args()
    track_mode = (
        "fast" if args.fast else (
            "monza" if args.monza else (
                "pwr" if args.pwr else (
                    "pwrg24" if args.pwrg24 else (args.track or TRACK_MODE)
                )
            )
        )
    )

    if Producer is None:
        raise RuntimeError("confluent_kafka is required to publish records to Kafka. Install confluent-kafka.")
    model = ClosedTrack(
        seed=SEED,
        track_mode=track_mode,
        no_anomaly=args.no_anomaly,
        one_anomaly=args.one_anomaly,
    )
    target = resolve_publish_target(args.target)
    producer_config = build_producer_config(target)
    producer = Producer(producer_config)
    publish(
        producer,
        model,
        str(producer_config["bootstrap.servers"]),
        target,
        no_anomaly=args.no_anomaly,
        one_anomaly=args.one_anomaly,
        max_laps=PWRG24_LAPS if track_mode == "pwrg24" else (3 if track_mode == "pwr" else None),
    )


if __name__ == "__main__":
    main()
