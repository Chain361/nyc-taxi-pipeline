"""Refresh the zone lookup and zone map in Bronze (Lambda), once per run and separate from the trip data.

A file that fails to download or does not look right keeps its previous copy; the error is raised after trying both.
"""
from __future__ import annotations

import json
import os

import urllib3

from job_utils import s3

# nyc_taxi.dim_zone (src/lib/ddl.sql) reads this CSV by column position.
LOOKUP_HEADER = ["LocationID", "Borough", "Zone", "service_zone"]

http = urllib3.PoolManager(retries=urllib3.Retry(2, backoff_factor=1), timeout=60)


def check_lookup(body: bytes) -> None:
    header = body.decode("utf-8-sig").splitlines()[0].replace('"', "").split(",")
    if header != LOOKUP_HEADER:
        raise ValueError(f"unexpected zone lookup header {header}")


def check_geojson(body: bytes) -> None:
    if not json.loads(body).get("features"):
        raise ValueError("zone GeoJSON has no features")


def handler(_event: dict, _context: object) -> None:
    errors = []
    for url, key, check in (
        (os.environ["ZONE_LOOKUP_URL"], "bronze/lookup/taxi_zone_lookup.csv", check_lookup),
        (os.environ["ZONES_GEOJSON_URL"], "bronze/geo/taxi_zones.geojson", check_geojson),
    ):
        try:
            response = http.request("GET", url)
            if response.status != 200:
                raise OSError(f"HTTP {response.status}")
            check(response.data)
            s3.put_object(Bucket=os.environ["BUCKET"], Key=key, Body=response.data)
            print(f"[OK] {url} -> {key} ({len(response.data)} bytes)")
        except Exception as e:  # one bad file must not stop the other
            errors.append(f"{key} from {url}: {e!r}")
    if errors:
        raise RuntimeError("; ".join(errors))
