"""Evaluate turn-speed estimates against the bundled Monaco telemetry lap.

Run from the repository root with ``python -m analysis.dev.evaluate_speed_on_turns``.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
from pathlib import Path
from statistics import mean, median

from pyproj import Transformer
from shapely.geometry import LineString

from analysis.predictions.prediction_models import LapDetector, MTurn, SpeedOnTurnsPred


DEV_DIR = Path(__file__).resolve().parent
DATA_PATH = DEV_DIR / "tracks" / "monaco_telemetry_f1.json"
DEFAULT_OUTPUT = DEV_DIR / "results" / "monaco_speed_on_turns.csv"
METERS_PER_DEGREE = 111_320.0


def _track_context(
    series: dict[str, list[float]],
) -> tuple[LineString, Transformer, list[MTurn], float]:
    """Build track geometry from this telemetry's own x/y trace.

    The bundled F1 x/y coordinates are about ten times larger than metres. Scale
    them to the recorded distance travelled so the position trace and speeds stay
    aligned without assuming the GeoJSON and telemetry share the same start point.
    """
    x_values, y_values = series["x"], series["y"]
    xy_length = sum(
        math.hypot(x1 - x0, y1 - y0)
        for x0, y0, x1, y1 in zip(x_values, y_values, x_values[1:], y_values[1:])
    )
    travelled_m = series["distance"][-1] - series["distance"][0]
    if xy_length <= 0 or travelled_m <= 0:
        raise ValueError("Telemetry position and distance series cannot define a track")
    coordinate_scale = travelled_m / xy_length
    coordinates = [
        (x * coordinate_scale / METERS_PER_DEGREE,
         y * coordinate_scale / METERS_PER_DEGREE)
        for x, y in zip(x_values, y_values)
    ]
    detector = LapDetector("GPS_LAT_DEG", "GPS_LON_DEG")
    detector.track_lon_lat = coordinates
    detector.curr_lap_num = detector.track_ready_lap
    track, _, _, _ = detector.find_track_data()
    if track is None or detector.track_meters is None or detector._project_to_meters is None:
        raise RuntimeError("Could not build track context from the telemetry position trace")
    if not detector.turns_lst:
        raise RuntimeError("No turns were found in the telemetry position trace")
    return detector.track_meters, detector._project_to_meters, detector.turns_lst, coordinate_scale


def _read_telemetry(path: Path) -> dict[str, list[float]]:
    with path.open(encoding="utf-8") as source:
        telemetry = json.load(source)["tel"]
    required = ("x", "y", "distance", "speed", "acc_y")
    missing = [name for name in required if name not in telemetry]
    if missing:
        raise ValueError(f"Telemetry is missing required series: {', '.join(missing)}")

    series = {name: telemetry[name] for name in required}
    lengths = {len(values) for values in series.values()}
    if len(lengths) != 1:
        raise ValueError("Telemetry series have different lengths")
    return series


def evaluate(data_path: Path = DATA_PATH) -> list[dict[str, float | int]]:
    """Replay the lap and return one row per turn with a valid estimate."""
    series = _read_telemetry(data_path)
    track_meters, project_to_meters, turns, coordinate_scale = _track_context(series)
    model = SpeedOnTurnsPred()
    model.set_turns(turns, track_meters, project_to_meters)

    rows: list[dict[str, float | int]] = []
    for x, y, speed, accel_lat in zip(
        series["x"], series["y"], series["speed"], series["acc_y"]
    ):
        lon = float(x) * coordinate_scale / METERS_PER_DEGREE
        lat = float(y) * coordinate_scale / METERS_PER_DEGREE
        prediction, observed_apex, turn_number = model.process_data(
            lon, lat, float(speed), float(accel_lat)
        )
        if prediction is None or observed_apex is None or turn_number is None:
            continue
        rows.append({
            "turn": int(turn_number),
            "predicted_safe_speed_kmh": float(prediction),
            "observed_apex_speed_kmh": float(observed_apex),
            "error_kmh": float(prediction - observed_apex),
        })

    # Close the final turn zone across the finish line when the sample ends inside it.
    if model.active is not None:
        lon = float(series["x"][0]) * coordinate_scale / METERS_PER_DEGREE
        lat = float(series["y"][0]) * coordinate_scale / METERS_PER_DEGREE
        prediction, observed_apex, turn_number = model.process_data(
            lon, lat, float(series["speed"][0]), float(series["acc_y"][0])
        )
        if prediction is not None and observed_apex is not None and turn_number is not None:
            rows.append({
                "turn": int(turn_number),
                "predicted_safe_speed_kmh": float(prediction),
                "observed_apex_speed_kmh": float(observed_apex),
                "error_kmh": float(prediction - observed_apex),
            })
    return rows


def _write_csv(path: Path, rows: list[dict[str, float | int]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(
            output,
            fieldnames=(
                "turn",
                "predicted_safe_speed_kmh",
                "observed_apex_speed_kmh",
                "error_kmh",
            ),
        )
        writer.writeheader()
        writer.writerows(rows)


def _report(rows: list[dict[str, float | int]]) -> str:
    if not rows:
        return "No turn estimates were produced; check telemetry progress and track alignment."
    errors = [float(row["error_kmh"]) for row in rows]
    abs_errors = [abs(error) for error in errors]
    baseline = median(float(row["observed_apex_speed_kmh"]) for row in rows)
    baseline_mae = mean(
        abs(baseline - float(row["observed_apex_speed_kmh"])) for row in rows
    )
    model_mae = mean(abs_errors)
    rmse = math.sqrt(mean(error * error for error in errors))
    return "\n".join((
        f"Turns evaluated: {len(rows)}",
        f"MAE: {model_mae:.1f} km/h",
        f"RMSE: {rmse:.1f} km/h",
        f"Mean signed error: {mean(errors):+.1f} km/h",
        f"Median-speed baseline MAE: {baseline_mae:.1f} km/h",
        f"MAE improvement vs baseline: {baseline_mae - model_mae:+.1f} km/h",
    ))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=DATA_PATH, help="F1 telemetry JSON")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT, help="Per-turn CSV output")
    args = parser.parse_args()

    rows = evaluate(args.data)
    print(_report(rows))
    if rows:
        _write_csv(args.output, rows)
        print(f"Per-turn results: {args.output}")


if __name__ == "__main__":
    main()
