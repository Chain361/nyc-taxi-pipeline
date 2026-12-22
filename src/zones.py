"""Refresh dim_zone from TLC's zone lookup. Its own task: if it fails the old rows stay and trips still load."""
from __future__ import annotations

import argparse
import csv
import urllib.request

from lake import TABLES, get_spark

URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
HEADER = ["LocationID", "Borough", "Zone", "service_zone"]


def parse(body: bytes) -> list[tuple]:
    header, *rows = csv.reader(body.decode("utf-8-sig").splitlines())
    if header != HEADER or not rows:
        raise ValueError(f"unexpected zone lookup: header {header}, {len(rows)} rows")
    return [(int(location_id), *names) for location_id, *names in rows]


def main() -> None:
    parser = argparse.ArgumentParser()
    for name in ("catalog", "schema"):
        parser.add_argument(f"--{name}", required=True)
    args = parser.parse_args()
    with urllib.request.urlopen(URL, timeout=60) as response:
        rows = parse(response.read())
    columns = ", ".join(f"{c} {t}" for c, t in TABLES["dim_zone"].items())
    zones = get_spark().createDataFrame(rows, columns)
    zones.write.mode("overwrite").saveAsTable(f"{args.catalog}.{args.schema}.dim_zone")
    print(f"[ZONES] {len(rows)} zones")


if __name__ == "__main__":
    main()
