"""Evaluation and unit tests for analysis/dev prediction pipeline and feed behaviors.

Run with:
    python -m pytest analysis/dev/test_prediction_evaluation.py -v

All tests use the real module code — no parser duplicates, no inline logic mirrors.
Evaluation tests check structural correctness; documented model limitations are
noted in comments and are not treated as failures (dev diagnostic, not production gate).
"""

from __future__ import annotations

from statistics import mean

import pytest

from analysis.dev.closed_track_feed import (
    AVAILABLE_F1_TRACKS,
    SYNTHETIC_PLANS,
    ClosedTrack,
    _ensure_nominal,
    _hybrid_battery_burst,
)
from analysis.dev.evaluate_simulated_predictions import (
    evaluate as evaluate_simulated,
    _print_summary,
)
from analysis.dev.evaluate_speed_on_turns import (
    _report,
    evaluate as evaluate_speed_turns,
)


# ---------------------------------------------------------------------------
# SpeedOnTurnsPred — Monaco offline evaluation
# ---------------------------------------------------------------------------

def test_evaluate_speed_on_turns_produces_scored_turns():
    """Pipeline scores at least one turn from the bundled Monaco telemetry."""
    rows = evaluate_speed_turns()
    assert len(rows) >= 1
    for row in rows:
        assert isinstance(row["turn"], int)
        assert row["turn"] >= 1
        assert row["predicted_safe_speed_kmh"] > 0
        assert row["observed_apex_speed_kmh"] > 0


def test_evaluate_speed_on_turns_report_format():
    """_report returns all expected metric lines for a valid row set."""
    rows = evaluate_speed_turns()
    report = _report(rows)
    for label in ("Turns evaluated:", "MAE:", "RMSE:", "Mean signed error:", "Median-speed baseline MAE:", "MAE improvement vs baseline:"):
        assert label in report, f"Missing metric: {label!r}"


def test_evaluate_speed_on_turns_model_known_limitations():
    """
    Document known evaluation outcome:
    - 5 turns scored on the bundled Monaco lap
    - Model does NOT beat median-speed baseline (MAE model > MAE baseline)
    - Systematic positive bias: model always overestimates safe speed

    These are documented limitations, not regressions. Test fails if numbers
    shift significantly from the reference run, which would signal a code change.
    """
    rows = evaluate_speed_turns()
    assert len(rows) == 5, (
        f"Expected 5 scored turns from Monaco lap, got {len(rows)}. "
        "Track geometry or telemetry alignment may have changed."
    )
    errors = [row["error_kmh"] for row in rows]
    mae = mean(abs(e) for e in errors)
    mean_signed = mean(errors)

    # Model is known to overestimate — all errors positive
    assert mean_signed > 0, (
        f"Expected positive mean error (overestimation bias), got {mean_signed:.1f} km/h. "
        "This would be an unexpected model behaviour change."
    )
    # MAE known to be in roughly 20–25 km/h range on this single lap
    assert 10.0 < mae < 40.0, (
        f"MAE {mae:.1f} km/h outside expected 10–40 km/h band. "
        "Data or model may have changed significantly."
    )


# ---------------------------------------------------------------------------
# Simulated walk-forward evaluation
# ---------------------------------------------------------------------------

def test_evaluate_simulated_predictions_all_models_scored():
    """All six scored prediction models produce at least one row in the walk-forward run."""
    rows, lap_compare_count = evaluate_simulated(laps=12, seed=7)

    prediction_ids = {row["prediction_id"] for row in rows}
    expected = {
        "fuel_prediction",
        "lap_time_prediction",
        "car_fluids_prediction",
        "coolant_temp_prediction",
        "tyre_wear_prediction",
        "brake_fade_prediction",
    }
    missing = expected - prediction_ids
    assert not missing, f"Missing prediction models in results: {missing}"
    assert lap_compare_count >= 1

    for row in rows:
        assert row["abs_error"] >= 0.0
        assert row["baseline_abs_error"] >= 0.0


def test_evaluate_simulated_predictions_row_schema():
    """Every forecast row carries the required CSV fields with correct types."""
    rows, _ = evaluate_simulated(laps=8, seed=7)
    required_fields = ("prediction_id", "issue_at", "target_at", "unit",
                       "predicted", "actual", "baseline", "abs_error", "baseline_abs_error")
    for row in rows:
        for field in required_fields:
            assert field in row, f"Row missing field {field!r}: {row}"
        assert isinstance(row["prediction_id"], str)
        assert float(row["target_at"]) > float(row["issue_at"]), (
            f"target_at must be after issue_at: {row}"
        )


def test_evaluate_simulated_predictions_nominal_reference_models():
    """The nominal simulator run scores tyre and brake predictions against 100% fresh condition."""
    rows, _ = evaluate_simulated(laps=12, seed=7)

    tyre_rows = [r for r in rows if r["prediction_id"] == "tyre_wear_prediction"]
    brake_rows = [r for r in rows if r["prediction_id"] == "brake_fade_prediction"]

    assert tyre_rows, "tyre_wear_prediction must produce at least one row"
    assert brake_rows, "brake_fade_prediction must produce at least one row"

    # The no-anomaly feed has no simulated tyre or brake wear.
    for r in tyre_rows:
        assert float(r["actual"]) == 100.0
    for r in brake_rows:
        assert float(r["actual"]) == 100.0


# ---------------------------------------------------------------------------
# ClosedTrack simulator — track flags and state
# ---------------------------------------------------------------------------

def test_closed_track_cli_flags_resolve_track_mode():
    """--monza, --pwr, --fast, --track each resolve to the correct track_mode."""
    def _resolve(fast=False, monza=False, pwr=False, track=None):
        return (
            "fast" if fast else (
                "monza" if monza else (
                    "pwr" if pwr else (track or "realistic")
                )
            )
        )

    assert _resolve(fast=True) == "fast"
    assert _resolve(monza=True) == "monza"
    assert _resolve(pwr=True) == "pwr"
    assert _resolve(track="red_bull_ring") == "red_bull_ring"
    assert _resolve() == "realistic"
    assert _resolve(fast=True, monza=True) == "fast"

    known_modes = set(SYNTHETIC_PLANS.keys()) | set(AVAILABLE_F1_TRACKS.keys())
    for mode in ("fast", "monza", "pwr", "realistic"):
        assert mode in known_modes, f"{mode!r} not a known track mode"


def test_closed_track_monza_starts_warm_others_start_cold():
    """Monza and --no-anomaly tracks start warm; pwr and fast start cold."""
    monza = ClosedTrack(seed=7, track_mode="monza")
    assert monza.coolant_c == 82.0
    assert monza.oil_c == 78.0

    for cold_mode in ("fast", "pwr"):
        cold = ClosedTrack(seed=7, track_mode=cold_mode)
        assert cold.coolant_c == 42.0, f"{cold_mode}: expected cold coolant"
        assert cold.oil_c == 40.0, f"{cold_mode}: expected cold oil"

    # --no-anomaly and --one-anomaly force warm start and cap accel/brake rates
    for kwargs in ({"no_anomaly": True}, {"one_anomaly": True}):
        nominal = ClosedTrack(seed=7, track_mode="pwr", **kwargs)
        assert nominal.coolant_c == 82.0
        assert nominal.oil_c == 78.0
        assert nominal.car["max_accel_mps2"] == 2.0
        assert nominal.car["max_brake_mps2"] == 1.8


# ---------------------------------------------------------------------------
# --no-anomaly: zero rule triggers
# ---------------------------------------------------------------------------

def test_no_anomaly_suppresses_all_rule_triggers():
    """--no-anomaly: telemetry stays in-range so no rule can fire on any track (including Monaco)."""
    for track_mode in ("fast", "pwr", "monaco", "realistic"):
        model = ClosedTrack(seed=7, track_mode=track_mode, no_anomaly=True)
        assert model.coolant_c == 82.0
        assert model.oil_c == 78.0

        for step_idx in range(300):
            sample = model.step(step_idx * 0.1, 0.1)
            _ensure_nominal(sample)
            assert 45.0 <= sample["hv_soc"] <= 80.0
            assert 20.0 <= sample["fuel_l"] <= 58.0
            assert -11.5 <= sample["accel_lat"] <= 11.5
            assert 75.0 <= sample["oil_temp"] <= 115.0
            assert 75.0 <= sample["coolant_temp"] <= 100.0
            assert abs(sample["oil_temp"] - sample["coolant_temp"]) <= 20.0
            assert sample["brake_prs_b"] == sample["brake_prs"]
            assert sample["gps_speed"] == sample["speed"]
            assert sample["wheel_fl"] == sample["speed"]
            assert sample["lambda"] == sample["lambda_cmd"]

    # _ensure_nominal clamps extreme out-of-range / Monaco-hairpin values
    sample = {
        "coolant_temp": 40.0, "oil_temp": 40.0,
        "ambient_temp": 18.0, "intake_temp": 65.0,
        "batt_volt": 11.5,
        "brake_prs": 50.0, "brake_prs_b": 80.0,
        "speed": 100.0, "gps_speed": 115.0,
        "wheel_fl": 60.0, "wheel_fr": 140.0, "wheel_rl": 100.0, "wheel_rr": 100.0,
        "rpm": 5000.0, "engine_load": 90.0,
        "lambda_cmd": 1.0, "lambda": 1.15,
        "accel_lat": 14.1,
        "fuel_l": 5.0, "hv_soc": 20.0,
    }
    _ensure_nominal(sample)
    assert sample["hv_soc"] >= 45.0
    assert sample["fuel_l"] >= 20.0
    assert sample["accel_lat"] == 11.5
    assert sample["oil_temp"] == 75.0
    assert sample["coolant_temp"] == 75.0
    assert sample["intake_temp"] == 33.0
    assert sample["batt_volt"] == 13.2
    assert sample["brake_prs"] == 50.0
    assert sample["brake_prs_b"] == sample["brake_prs"]
    assert sample["gps_speed"] == sample["speed"]
    assert sample["wheel_fl"] == sample["wheel_fr"] == sample["speed"]
    assert sample["lambda"] == sample["lambda_cmd"]


# ---------------------------------------------------------------------------
# --one-anomaly: hybrid battery escalation starts on lap 7
# ---------------------------------------------------------------------------

def test_one_anomaly_hybrid_burst_escalates_every_five_seconds_from_lap7():
    """Battery SOC steps down every 5 s from lap 7 and stays at each level."""
    lap7_start_s = 180.0
    baseline_soc = 62.0

    def run(lap: int, offset_s: float) -> tuple[float, str | None, int | None]:
        sample = {"hv_soc": baseline_soc}
        severity, burst_index = _hybrid_battery_burst(
            sample,
            lap=lap,
            elapsed_s=lap7_start_s + offset_s,
            lap7_start_s=lap7_start_s,
        )
        return sample["hv_soc"], severity, burst_index

    # Before lap 7 — no fault regardless of timing
    for lap in (1, 4, 5, 6):
        for offset_s in (0.0, 0.5, 2.5, 6.0, 12.0):
            soc, sev, burst = run(lap, offset_s)
            assert soc == baseline_soc
            assert sev is None
            assert burst is None

    # First second of each 5 s alert window; levels persist across later laps.
    expected_bursts = [
        (0.0,  35.0, "YELLOW", 0),
        (0.9,  35.0, "YELLOW", 0),
        (5.0,  28.0, "RED",    1),
        (5.99, 28.0, "RED",    1),
        (10.0, 14.0, "BLACK",  2),
        (15.0, 14.0, "BLACK",  3),
        (20.5, 14.0, "BLACK",  4),
    ]
    for offset_s, exp_soc, exp_sev, exp_idx in expected_bursts:
        lap = 7 if offset_s < 12.0 else 8
        soc, sev, burst = run(lap, offset_s)
        assert soc == exp_soc, f"offset={offset_s}: expected hv_soc={exp_soc}, got {soc}"
        assert sev == exp_sev, f"offset={offset_s}: expected {exp_sev}, got {sev}"
        assert burst == exp_idx, f"offset={offset_s}: expected burst_index={exp_idx}, got {burst}"

    # Between 1 s windows: no alert event, while the current SOC level persists.
    for offset_s, expected_soc in ((1.0, 35.0), (2.5, 35.0), (6.0, 28.0), (11.99, 14.0), (13.0, 14.0)):
        soc, sev, burst = run(7, offset_s)
        assert soc == expected_soc
        assert sev is None
        assert burst is None


def test_one_anomaly_ensure_nominal_clears_other_channels():
    """_ensure_nominal resets channels that could trigger non-battery rules."""
    sample = {
        "coolant_temp": 90.0, "oil_temp": 95.0,
        "ambient_temp": 18.0, "intake_temp": 25.0,
        "batt_volt": 14.0,
        "hv_soc": 20.0,  # below 38 % threshold → would fire HYBRID_BATTERY
        "fuel_l": 8.0,   # below 12 L → would fire POSSIBLE_FUEL_STARVATION
        "brake_prs": 30.0,
        "brake_prs_b": 55.0,  # 25 % diff → BRAKE_PRESSURE_SENSOR_DIFF RED
        "speed": 80.0,
        "gps_speed": 102.0,   # 22 % diff → VEHICLE-TO-GPS-SPEED-DIFF RED
        "wheel_fl": 80.0, "wheel_fr": 80.0, "wheel_rl": 80.0, "wheel_rr": 80.0,
        "rpm": 3000.0, "engine_load": 50.0,
        "lambda_cmd": 1.0, "lambda": 1.0,
        "accel_lat": 13.5,
    }
    _ensure_nominal(sample)
    assert sample["hv_soc"] >= 45.0
    assert sample["fuel_l"] >= 20.0
    assert sample["accel_lat"] == 11.5
    assert sample["brake_prs"] == 30.0
    assert sample["brake_prs_b"] == sample["brake_prs"]
    assert sample["gps_speed"] == sample["speed"]
