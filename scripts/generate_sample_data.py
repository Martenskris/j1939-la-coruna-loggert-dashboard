from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

OUT_DIR = Path(__file__).resolve().parents[1] / "sample_data"
OUT_DIR.mkdir(parents=True, exist_ok=True)

rng = np.random.default_rng(42)
start = pd.Timestamp("2026-06-01 08:00:00")
periods = 60 * 20
base_time = pd.date_range(start=start, periods=periods, freq="1s")
vehicles = ["TRUCK-001", "TRUCK-002"]
signals = [
    {"pgn": 61444, "spn": 190, "signal_name": "Engine speed", "unit": "rpm", "base": 950, "scale": 220},
    {"pgn": 65265, "spn": 84, "signal_name": "Wheel based vehicle speed", "unit": "km/h", "base": 55, "scale": 25},
    {"pgn": 65262, "spn": 110, "signal_name": "Engine coolant temperature", "unit": "degC", "base": 84, "scale": 6},
    {"pgn": 65266, "spn": 183, "signal_name": "Fuel rate", "unit": "L/h", "base": 14, "scale": 5},
    {"pgn": 65263, "spn": 100, "signal_name": "Engine oil pressure", "unit": "kPa", "base": 320, "scale": 45},
]

rows = []
for vehicle in vehicles:
    phase = rng.random() * 3.14
    for i, timestamp in enumerate(base_time):
        trip_id = f"{vehicle}-TRIP-A"
        wave = np.sin(i / 60 + phase)
        for signal in signals:
            value = signal["base"] + signal["scale"] * wave + rng.normal(0, signal["scale"] * 0.08)
            if signal["signal_name"] == "Wheel based vehicle speed":
                value = max(0, value)
            rows.append(
                {
                    "timestamp": timestamp,
                    "vehicle_id": vehicle,
                    "trip_id": trip_id,
                    "pgn": signal["pgn"],
                    "spn": signal["spn"],
                    "signal_name": signal["signal_name"],
                    "value": round(float(value), 3),
                    "unit": signal["unit"],
                }
            )

long_df = pd.DataFrame(rows)
long_df.to_parquet(OUT_DIR / "j1939_sample_long.parquet", index=False)

wide = long_df.pivot_table(
    index=["timestamp", "vehicle_id", "trip_id"], columns="signal_name", values="value", aggfunc="mean"
).reset_index()
wide.columns.name = None
wide.to_parquet(OUT_DIR / "j1939_sample_wide.parquet", index=False)

print(f"Wrote {OUT_DIR / 'j1939_sample_long.parquet'}")
print(f"Wrote {OUT_DIR / 'j1939_sample_wide.parquet'}")
