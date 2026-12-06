"""
Rewrites closed_track_feed.py:
- keep_nominal driven only by self.no_anomaly (removes track_mode=="fast" exception)
- Removes apply_battery_fault, resolve_track_mode, fast_only_one everywhere
- Removes --fast-only-one CLI flag
- Adds --one-anomaly CLI flag (independent of track selection)
- publish() accepts one_anomaly kwarg: suppresses all anomalies + ensures nominal
  telemetry except the escalating hybrid battery burst on lap 8
"""
import re
import pathlib

FEED = pathlib.Path(__file__).parent.parent / "closed_track_feed.py"
text = FEED.read_text(encoding="utf-8")

# ── 1. keep_nominal: drop fast track exception ───────────────────────────────
text = text.replace(
    '        keep_nominal = self.no_anomaly or self.track_mode == "fast"\n',
    '        keep_nominal = self.no_anomaly\n',
    1,
)
assert 'keep_nominal = self.no_anomaly or' not in text, "step 1 failed"

# ── 2. warm_start: fast track no longer starts warm ──────────────────────────
text = text.replace(
    '        warm_start = track_mode in {"monza", "fast"} or no_anomaly\n',
    '        warm_start = track_mode == "monza" or no_anomaly\n',
    1,
)
# also handle original variant if present
text = text.replace(
    '        warm_start = track_mode == "monza" or no_anomaly\n'
    '        self.coolant_c = 82.0 if warm_start else 42.0\n',
    '        warm_start = track_mode == "monza" or no_anomaly\n'
    '        self.coolant_c = 82.0 if warm_start else 42.0\n',
    1,
)

# ── 3. Replace apply_battery_fault + publish + resolve_track_mode + main ─────
# Find start of apply_battery_fault
marker_start = "\ndef apply_battery_fault("
marker_end = '\nif __name__ == "__main__":'
idx_s = text.find(marker_start)
idx_e = text.find(marker_end)
assert idx_s != -1, "apply_battery_fault not found"
assert idx_e != -1, "__main__ not found"

REPLACEMENT = r'''

def _hybrid_battery_burst(
    sample: dict[str, float],
    *,
    lap: int,
    elapsed_s: float,
    lap8_start_s: float | None,
) -> tuple[str | None, int | None]:
    """Inject escalating hybrid battery fault on lap 8 (YELLOW→RED→BLACK every 5 s).

    Returns (severity_label, burst_index) during a 1-second fault window, else (None, None).
    """
    if lap != 8:
        return None, None
    t = 0.0 if lap8_start_s is None else elapsed_s - lap8_start_s
    if (t % 5.0) >= 1.0:
        return None, None
    burst_index = int(t // 5.0)
    if burst_index == 0:
        sample["hv_soc"] = 35.0   # <= 38 % threshold → YELLOW
        return "YELLOW", burst_index
    if burst_index == 1:
        sample["hv_soc"] = 25.0   # <= 30 % threshold → RED
        return "RED", burst_index
    sample["hv_soc"] = 10.0       # <= 15 % threshold → BLACK
    return "BLACK", burst_index


def _ensure_nominal(sample: dict[str, float]) -> None:
    """Pin telemetry values so no rule other than hv_soc can fire.

    Rules suppressed:
      BRAKE_PRESSURE_SENSOR_DIFF    – brake_prs_b == brake_prs (delta = 0)
      VEHICLE-TO-GPS-SPEED-DIFF     – gps_speed == speed (delta = 0)
      LOW_FUEL_LEVEL / POSSIBLE_FUEL_STARVATION  – fuel_l >= 15 L
      HYBRID_BATTERY_CHARGE_LEVEL   – hv_soc >= 45 % (above 38 % YELLOW threshold)
        (overridden to fault value by _hybrid_battery_burst when desired)
    Engine temperatures and batt_volt are already in-range from the simulator;
    lambda/STFT stay near-stoichiometric unless anomaly_feed mutates them.
    """
    sample["brake_prs_b"] = sample["brake_prs"]
    sample["gps_speed"] = sample["speed"]
    if sample["fuel_l"] < 15.0:
        sample["fuel_l"] = 15.0
    if sample["hv_soc"] < 45.0:
        sample["hv_soc"] = 45.0


def publish(
    producer: Producer,
    model: ClosedTrack,
    bootstrap: str,
    target: str,
    *,
    no_anomaly: bool = False,
    one_anomaly: bool = False,
):
    """Publish closed-track telemetry.

    Anomaly modes (mutually exclusive, CLI enforces this):
      no_anomaly  — zero anomalies; all telemetry stays nominal; no rule can fire.
      one_anomaly — only the escalating hybrid battery alert fires, on lap 8 only;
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
    window_ns = int(CONFIG.get("batch_window_ms", 500)) * 1_000_000
    if window_ns > MAX_DELTA_NS:
        raise ValueError("batch_window_ms must not exceed 2000, the delta cap on `data`")

    buffers: dict[str, list[tuple[int, float]]] = defaultdict(list)
    next_due_s = {name: 0.0 for name in CHANNELS}
    last_values: dict[str, float] = {}
    last_battery_log_s: float | None = None
    lap8_start_s: float | None = None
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

    anomaly_label = " | no-anomaly" if no_anomaly else (" | one-anomaly" if one_anomaly else "")
    print(
        f"Target: {target} | Publishing {topic} to {bootstrap} | "
        f"Track: '{model.track_mode}'{anomaly_label} | "
        f"Perimeter: {model.perimeter_m:.2f} m | "
        f"Corners: {model.corner_count} | "
        f"Start: ({model.car['start_lat']:.5f}, {model.car['start_lon']:.5f})",
        flush=True,
    )

    try:
        while True:
            sample = model.step(elapsed_s, tick_s)

            # Lap-8 tracker for one_anomaly burst timing
            if one_anomaly and lap == 8 and lap8_start_s is None:
                lap8_start_s = elapsed_s

            # Apply anomaly mode
            if no_anomaly or model.no_anomaly:
                _ensure_nominal(sample)
            elif one_anomaly:
                _ensure_nominal(sample)
                severity, burst_index = _hybrid_battery_burst(
                    sample, lap=lap, elapsed_s=elapsed_s, lap8_start_s=lap8_start_s,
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

                if model.distance_m >= lap * model.perimeter_m:
                    miss_m = _miss_m(
                        model.latitude, model.longitude,
                        model.car["start_lat"], model.car["start_lon"],
                    )
                    print(
                        f"Lap {lap} complete: {messages} messages published, "
                        f"closure gap: {miss_m:.2f} m",
                        flush=True,
                    )
                    lap += 1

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

            if model.distance_m >= lap * model.perimeter_m:
                miss_m = _miss_m(
                    model.latitude, model.longitude,
                    model.car["start_lat"], model.car["start_lon"],
                )
                print(
                    f"Lap {lap} complete: {messages} messages published, "
                    f"closure gap: {miss_m:.2f} m",
                    flush=True,
                )
                lap += 1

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
        help="Use the PWR Wroclaw closed campus loop",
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
            "Disable all anomalies and keep telemetry nominal — no rule fires on any track"
        ),
    )
    anomaly_args.add_argument(
        "--one-anomaly",
        action="store_true",
        help=(
            "Only the escalating hybrid battery alert fires (YELLOW->RED->BLACK every 5 s "
            "on lap 8); all other anomalies and rule triggers are suppressed — works on any track"
        ),
    )
    args = parser.parse_args()
    track_mode = (
        "fast" if args.fast else (
            "monza" if args.monza else (
                "pwr" if args.pwr else (args.track or TRACK_MODE)
            )
        )
    )

    if Producer is None:
        raise RuntimeError("confluent_kafka is required to publish records to Kafka. Install confluent-kafka.")
    model = ClosedTrack(seed=SEED, track_mode=track_mode, no_anomaly=args.no_anomaly)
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
    )

'''

text = text[:idx_s] + REPLACEMENT + text[idx_e:]

FEED.write_text(text, encoding="utf-8")
print("Written OK, length =", len(text))
