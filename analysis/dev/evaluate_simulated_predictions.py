"""Walk-forward checks for predictions with targets in the closed-track simulator.

Run from the repository root with ``python -m analysis.dev.evaluate_simulated_predictions``.
The scores describe this deterministic development simulator, not real-car accuracy.
"""

from __future__ import annotations

import argparse
import csv
import math
from collections import defaultdict
from pathlib import Path
from statistics import mean
from unittest.mock import patch

from pyproj import Transformer
from shapely.geometry import LineString

from analysis.dev.closed_track_feed import ClosedTrack
from analysis.predictions.prediction_models import (
    CarFluidsPred,
    CoolantTempPred,
    LapTimePred,
    LackOfFuelPred,
    MPoint,
    TyreWearPred,
    BrakeFadePred,
    LapComparePred,
)


DEV_DIR = Path(__file__).resolve().parent
DEFAULT_OUTPUT = DEV_DIR / "results" / "simulated_prediction_forecasts.csv"
DT_S = 0.1
EVAL_RATE_S = 0.5
def _simulate(laps: int, seed: int) -> list[dict[str, float | int]]:
    # Keep the forecast target nominal: the simulator's non-nominal wear profile
    # is reserved for anomaly demonstrations, not baseline prediction scoring.
    car = ClosedTrack(seed=seed, track_mode="fast", no_anomaly=True)
    samples: list[dict[str, float | int]] = []
    max_steps = int(laps * car.perimeter_m / 2.0 / DT_S) + 100
    for step in range(max_steps):
        elapsed_s = (step + 1) * DT_S
        values = car.step(elapsed_s, DT_S)
        lap_index = int(car.distance_m // car.perimeter_m)
        samples.append({
            "time_s": elapsed_s,
            "lap_index": lap_index,
            "distance_m": car.distance_m,
            "lap_progress": (car.distance_m % car.perimeter_m) / car.perimeter_m,
            **values,
        })
        if lap_index >= laps:
            break
    return samples


def _model_signals(sample: dict[str, float | int]) -> tuple[float, float, float, float, float, float]:
    return (
        float(sample["oil_temp"]),
        float(sample["rpm"]),
        float(sample["engine_load"]),
        float(sample["speed"]),
        float(sample["ambient_temp"]),
        float(sample["coolant_temp"]),
    )


def _add_row(
    rows: list[dict[str, float | int | str]],
    prediction_id: str,
    predicted: float,
    actual: float,
    baseline: float,
    issue: float,
    target: float,
    unit: str,
) -> None:
    rows.append({
        "prediction_id": prediction_id,
        "issue_at": round(issue, 2),
        "target_at": round(target, 2),
        "unit": unit,
        "predicted": predicted,
        "actual": actual,
        "baseline": baseline,
        "abs_error": abs(predicted - actual),
        "baseline_abs_error": abs(baseline - actual),
    })


def evaluate(laps: int = 12, seed: int = 7) -> tuple[list[dict[str, float | int | str]], int]:
    """Run a deterministic synthetic session and score fuel, lap, oil and coolant forecasts."""
    samples = _simulate(laps, seed)
    if not samples:
        raise RuntimeError("The closed-track simulator produced no telemetry")

    # LapTimePred requires a track projection. Use the simulated first lap so its
    # position trace and subsequent laps share the same geometry and start point.
    first_lap = [sample for sample in samples if sample["lap_index"] == 0]
    transformer = Transformer.from_crs("EPSG:4326", "EPSG:3857", always_xy=True)
    track = LineString([
        transformer.transform(float(sample["gps_lon"]), float(sample["gps_lat"]))
        for sample in first_lap
    ])
    if track.length <= 0:
        raise RuntimeError("The simulated first lap did not produce usable GPS geometry")

    fuel_model = LackOfFuelPred()
    # The model only checks that a start point has been set; GPS lap detection is
    # represented directly by distance crossings in this offline replay.
    fuel_model.set_start_point(
        MPoint(lat=float(first_lap[0]["gps_lat"]), lon=float(first_lap[0]["gps_lon"]))
    )
    lap_model = LapTimePred()
    lap_model.set_track(track, transformer)
    tyre_model = TyreWearPred(good_tyre_laps=2, warmup_laps=1, trend_window=3)
    brake_model = BrakeFadePred(good_brakes_laps=2, warmup_laps=1, trend_window=3)
    lap_compare_model = LapComparePred()
    fluids_model = CarFluidsPred()
    coolant_model = CoolantTempPred()
    fluids_model.pipeline.set_params(random_state=seed)
    coolant_model.regressor.set_params(random_state=seed)
    fluids_model.set_race_start_time(0)
    coolant_model.set_race_start_time(0)

    rows: list[dict[str, float | int | str]] = []
    pending_fuel: dict[int, tuple[float, float]] = {}
    pending_lap_time: dict[int, tuple[float, float]] = {}
    previous_lap_fuel: float | None = None
    previous_lap_burn: float | None = None
    previous_lap_time: float | None = None
    last_lap_index = 0
    lap_start_s = 0.0
    lap_compare_count = 0
    virtual_clock_ns = [0]
    horizon_ticks = int(60.0 / DT_S)
    sample_stride = round(EVAL_RATE_S / DT_S)

    with patch(
        "analysis.predictions.prediction_models.time.time_ns",
        side_effect=lambda: virtual_clock_ns[0],
    ):
        for sample_index in range(sample_stride - 1, len(samples), sample_stride):
            sample = samples[sample_index]
            now_s = float(sample["time_s"])
            virtual_clock_ns[0] = int(now_s * 1_000_000_000)
            completed_laps = int(sample["lap_index"])
            crossed = completed_laps > last_lap_index
            lap_time_s = now_s - lap_start_s

            # Score forecasts for the lap that has just completed before adding
            # forecasts issued at this crossing for the next lap.
            if crossed:
                if completed_laps in pending_fuel:
                    predicted, baseline = pending_fuel.pop(completed_laps)
                    _add_row(rows, "fuel_prediction", predicted, float(sample["fuel_l"]), baseline,
                             now_s - lap_time_s, now_s, "L")
                if completed_laps in pending_lap_time:
                    predicted, baseline = pending_lap_time.pop(completed_laps)
                    _add_row(rows, "lap_time_prediction", predicted, lap_time_s, baseline,
                             now_s - lap_time_s, now_s, "s")
                previous_lap_time = lap_time_s
                current_fuel = float(sample["fuel_l"])
                if previous_lap_fuel is not None:
                    previous_lap_burn = previous_lap_fuel - current_fuel
                previous_lap_fuel = current_fuel
                lap_start_s = now_s
                last_lap_index = completed_laps

            current_lap = completed_laps + 1
            fuel_model.fill(crossed, current_lap, float(sample["fuel_l"]), float(sample["speed"]))
            fuel_result = fuel_model.process_data(crossed, current_lap)
            if fuel_result is not None:
                predicted_fuel = float(fuel_result[2])
                if previous_lap_burn is not None:
                    baseline = float(sample["fuel_l"]) - previous_lap_burn
                    pending_fuel[current_lap] = (predicted_fuel, baseline)

            lon, lat = float(sample["gps_lon"]), float(sample["gps_lat"])
            oil_temp, rpm, engine_load, speed, ambient_temp, coolant_temp = _model_signals(sample)
            lap_model.fill(lon, lat, lap_time_s, speed, float(sample["hv_soc"]), rpm)
            lap_result = lap_model.process_data(crossed, lap_time_s)
            if lap_result is not None:
                predicted_lap, _split = lap_result
                if previous_lap_time is not None:
                    pending_lap_time[current_lap] = (float(predicted_lap), previous_lap_time)

            tyre_model.fill(
                float(sample["steer_angle"]), speed, float(sample["accel_long"]),
                float(sample["brake_prs"]), float(sample["accel_pedal"]),
                float(sample["accel_lat"]),
                track_position=float(sample["lap_progress"]),
            )
            tyre_prediction = tyre_model.process_data(crossed)
            brake_model.fill(
                float(sample["steer_angle"]), speed, float(sample["accel_long"]),
                float(sample["brake_prs"]), float(sample["hv_soc"]), ambient_temp,
                track_position=float(sample["lap_progress"]),
            )
            brake_prediction = brake_model.process_data(crossed)
            lap_compare_result = lap_compare_model.process_data(
                crossed, lap_time_s, current_lap, speed,
                float(sample["hv_soc"]), float(sample["brake_prs"]),
            )

            if crossed:
                target_lap_end = now_s + lap_time_s
                if tyre_prediction is not None:
                    _add_row(rows, "tyre_wear_prediction", float(tyre_prediction), 100.0,
                             100.0, now_s, target_lap_end, "% fresh (simulator nominal)")
                if brake_prediction is not None:
                    _add_row(rows, "brake_fade_prediction", float(brake_prediction), 100.0,
                             100.0, now_s, target_lap_end, "% fresh (simulator nominal)")
                if lap_compare_result is not None:
                    lap_compare_count += 1

            fluids_model.fill(oil_temp, rpm, engine_load, speed, ambient_temp)
            oil_prediction = fluids_model.process_data(oil_temp, rpm, engine_load, speed, ambient_temp)
            coolant_model.fill(coolant_temp, oil_temp, rpm, engine_load, speed, ambient_temp)
            coolant_prediction = coolant_model.process_data(
                coolant_temp, oil_temp, rpm, engine_load, speed, ambient_temp
            )

            target_index = sample_index + horizon_ticks
            if target_index >= len(samples):
                continue
            future = samples[target_index]
            target_s = float(future["time_s"])
            if oil_prediction is not None:
                _add_row(rows, "car_fluids_prediction", float(oil_prediction), float(future["oil_temp"]),
                         oil_temp, now_s, target_s, "°C")
            if coolant_prediction is not None:
                _add_row(rows, "coolant_temp_prediction", float(coolant_prediction),
                         float(future["coolant_temp"]), coolant_temp, now_s, target_s, "°C")

    return rows, lap_compare_count


def _write_csv(path: Path, rows: list[dict[str, float | int | str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = (
        "prediction_id", "issue_at", "target_at", "unit", "predicted", "actual",
        "baseline", "abs_error", "baseline_abs_error",
    )
    with path.open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def _print_summary(rows: list[dict[str, float | int | str]]) -> None:
    grouped: dict[str, list[dict[str, float | int | str]]] = defaultdict(list)
    for row in rows:
        grouped[str(row["prediction_id"])].append(row)
    if not grouped:
        print("No forecasts were available to score.")
        return
    for prediction_id, group in grouped.items():
        errors = [float(row["abs_error"]) for row in group]
        baseline_errors = [float(row["baseline_abs_error"]) for row in group]
        rmse = math.sqrt(mean((float(row["predicted"]) - float(row["actual"])) ** 2 for row in group))
        improvement = mean(baseline_errors) - mean(errors)
        unit = group[0]["unit"]
        print(
            f"{prediction_id}: n={len(group)}, MAE={mean(errors):.3f} {unit}, "
            f"RMSE={rmse:.3f} {unit}, baseline MAE={mean(baseline_errors):.3f} {unit}, "
            f"improvement={improvement:+.3f} {unit}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--laps", type=int, default=12, help="Number of simulated laps (default: 12)")
    parser.add_argument("--seed", type=int, default=7, help="Deterministic simulation seed")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT, help="Forecast-level CSV path")
    args = parser.parse_args()
    if args.laps < 4:
        parser.error("--laps must be at least 4 to allow walk-forward training and scoring")

    rows, lap_compare_count = evaluate(args.laps, args.seed)
    _print_summary(rows)
    print(f"lap_compare_prediction: {lap_compare_count} lap summaries generated (descriptive, not forecast-scored)")
    _write_csv(args.output, rows)
    print(f"Forecast rows: {len(rows)} ({args.output})")


if __name__ == "__main__":
    main()
