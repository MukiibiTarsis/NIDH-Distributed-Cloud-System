
"""NIDH synthetic data generator.

Generates vaccination batches and temperature sensor readings.
All identifiers and records are synthetic.

Vaccination output is compatible with the existing NIDH API.
Sensor output is generated separately for testing and development.
"""

import argparse
import json
import random

from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4, uuid5, NAMESPACE_URL


VACCINES = [
    "BCG",
    "OPV",
    "PENTA",
    "PCV",
    "ROTA",
    "IPV",
    "MCV",
]


def make_vaccination_batch(n=10, seed=None):
    """Generate an API-compatible synthetic vaccination batch."""

    if not 1 <= n <= 500:
        raise ValueError("Vaccination batch size must be 1 to 500")

    if seed is None:
        seed = uuid4().hex

    seed = str(seed)
    rng = random.Random(seed)

    timestamp = datetime.now(timezone.utc).isoformat()
    records = []
    used_child_ids = set()

    for i in range(n):
        facility_number = rng.randint(1, 160)
        district_number = 1 + (facility_number - 1) % 150

        # Annex B requires UUID version 4 for record IDs.
        record_id = str(uuid4())

        # Synthetic child IDs must contain exactly 10 digits.
        child_number = (
            uuid5(
                NAMESPACE_URL,
                f"{seed}-child-{i}",
            ).int % (10 ** 10)
        )

        child_id = f"SYN-{child_number:010d}"

        # Prevent repeated child IDs within one generated batch.
        while child_id in used_child_ids:
            child_number = (child_number + 1) % (10 ** 10)
            child_id = f"SYN-{child_number:010d}"

        used_child_ids.add(child_id)

        record = {
            "record_id": record_id,
            "child_id": child_id,
            "facility_id": f"F{facility_number:04d}",
            "district_id": f"D{district_number:03d}",
            "vaccine_code": rng.choice(VACCINES),
            "dose_no": rng.randint(1, 3),
            "batch_no": "SYN-VACCINE-BATCH-01",
            "device_id": f"SYN-DEVICE-{facility_number:04d}",
            "administered_at": timestamp,
            "device_ts": timestamp,
            "payload": "X" * 700,
        }

        records.append(record)

    return {
        "batch_id": f"SYN-BATCH-{uuid4()}",
        "records": records,
    }


def make_sensor_data(n=10, seed=None):
    """Generate synthetic vaccine-fridge temperature readings."""

    rng = random.Random(str(seed)) if seed is not None else random.Random()

    readings = []
    start_time = datetime.now(timezone.utc)

    for i in range(n):
        facility_number = 1 + (i % 160)

        # Each successive reading represents another minute.
        reading_time = start_time + timedelta(minutes=i)

        reading = {
            "sensor_id": f"SYN-SENSOR-{facility_number:04d}",
            "facility_id": f"F{facility_number:04d}",
            "ts": reading_time.isoformat(),
            "temp_c": round(rng.uniform(1.0, 11.0), 2),
        }

        readings.append(reading)

    return readings


def main():
    parser = argparse.ArgumentParser(
        description="Generate wholly synthetic NIDH test data."
    )

    parser.add_argument(
        "--kind",
        choices=["vaccination", "sensor"],
        default="vaccination",
        help="Type of synthetic data to generate.",
    )

    parser.add_argument(
        "--records",
        type=int,
        default=10,
        help="Number of records to generate.",
    )

    parser.add_argument(
        "--seed",
        default=None,
        help="Optional seed for repeatable synthetic attributes.",
    )

    parser.add_argument(
        "--output",
        default=None,
        help="Path to the generated JSON file.",
    )

    args = parser.parse_args()

    if not 1 <= args.records <= 500:
        parser.error("--records must be between 1 and 500")

    if args.kind == "vaccination":
        data = make_vaccination_batch(
            n=args.records,
            seed=args.seed,
        )

        default_output = "artifacts/example_batch.json"

    else:
        data = make_sensor_data(
            n=args.records,
            seed=args.seed,
        )

        default_output = "artifacts/sensor_readings.json"

    output_path = Path(args.output or default_output)

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    output_path.write_text(
        json.dumps(data, indent=2),
        encoding="utf-8",
    )

    print(f"Generated: {args.kind}")
    print(f"Output file: {output_path}")
    print(f"Records: {args.records}")

    if args.kind == "vaccination":
        print(f"Batch ID: {data['batch_id']}")


if __name__ == "__main__":
    main()
