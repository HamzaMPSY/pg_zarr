"""Check a compare.py run, print medians and optionally save a compact record."""

import argparse
import csv
import json
from math import isfinite
from pathlib import Path
from statistics import median

ENGINES = ("pg_default", "pg_manifest", "pg_reuse", "xarray", "zarr")
STATES = ("first", "repeat")


def measurements(run):
    rounds = run["rounds"]
    reference = run["reference"]
    if rounds not in (1, 5) or len(reference) != 13:
        raise ValueError("Expected one or five rounds and 13 reference rows")

    pending = {
        (i, engine, state)
        for i in range(1, rounds + 1)
        for engine in ENGINES
        for state in STATES
    }
    rows = []
    for trial in run["trials"]:
        key = trial["round"], trial["engine"], trial["state"]
        seconds = trial["seconds"]
        if (
            key not in pending
            or trial["verified"] is not True
            or trial["regions"] != reference
            or not isfinite(seconds)
            or seconds <= 0
        ):
            raise ValueError(f"Unexpected, duplicate or unverified measurement {key}")
        pending.remove(key)
        row = {k: trial[k] for k in ("round", "engine", "state", "seconds")}
        counters = (
            "gets",
            "metadata_gets",
            "coordinate_gets",
            "data_gets",
            "encoded_bytes",
            "data_bytes",
        )
        row.update((k, trial["io"][k]) for k in counters)
        # The Python readers keep the manifest open for their repeat.
        metadata = 16 if trial["engine"] == "pg_default" else 1
        if trial["engine"] in ("xarray", "zarr") and trial["state"] == "repeat":
            metadata = 0
        if (
            any(type(row[k]) is not int for k in counters)
            or row["metadata_gets"] != metadata
            or row["coordinate_gets"] != 3
            or row["data_gets"] != 1
            or row["gets"] != metadata + 4
            or not 0 < row["data_bytes"] < row["encoded_bytes"]
        ):
            raise ValueError(f"Unexpected ERA5 counters for {key}")
        rows.append(row)
    if pending:
        raise ValueError(f"Missing {len(pending)} measurements")
    return rows


def report(run, save):
    rows = measurements(run)
    print("| Reader | First (s) | Repeat (s) | GETs first / repeat |")
    print("| --- | ---: | ---: | ---: |")
    for name in ENGINES:
        first, repeat = [
            [r for r in rows if r["engine"] == name and r["state"] == state]
            for state in STATES
        ]
        a, b = (median(r["seconds"] for r in group) for group in (first, repeat))
        x, y = (median(r["gets"] for r in group) for group in (first, repeat))
        print(f"| {name} | {a:.3f} | {b:.3f} | {x} / {y} |")

    if save:
        # All trials matched this exact set of rows. Store it once.
        save.mkdir(parents=True, exist_ok=False)
        with (save / "trials.csv").open("w", newline="") as out:
            writer = csv.DictWriter(out, fieldnames=list(rows[0]), lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
        inputs = {k: v for k, v in run.items() if k != "trials"}
        (save / "run.json").write_text(
            json.dumps(inputs, indent=2, allow_nan=False) + "\n"
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path, help="JSON output from compare.py")
    parser.add_argument(
        "--save", type=Path, help="New directory for run.json and trials.csv"
    )
    args = parser.parse_args()
    report(json.loads(args.run.read_text()), args.save)
