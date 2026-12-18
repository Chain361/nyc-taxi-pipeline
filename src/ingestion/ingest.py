"""Bronze ingest (Glue Python shell): TLC parquet per type for one month.

Exits non-zero on any failure. Re-runs skip a file only if the S3 copy has the same size as the source.
"""
from __future__ import annotations

import pyarrow.fs
import pyarrow.parquet as pq
import requests

from job_utils import parse_args, parse_taxi_types, s3, s3_size, write_json
from taxi_types import bronze_prefix, manifest_key, tlc_file_name, tlc_url

TIMEOUT_SECONDS = (10, 300)  # (connect, read)


def source_size(url: str) -> int | None:
    """Content-Length of the source, or None if unusable (missing, 0 or compressed)."""
    response = requests.head(url, timeout=TIMEOUT_SECONDS, allow_redirects=True)
    response.raise_for_status()
    if response.headers.get("Content-Encoding"):
        return None  # length is of the compressed body, not what lands in S3
    length = int(response.headers.get("Content-Length") or 0)
    return length or None


def upload(url: str, bucket: str, key: str) -> None:
    """Stream url -> S3, skipping only when a copy of the known source size exists.

    A truncated upload is deleted and raises."""
    expected = source_size(url)
    existing = s3_size(bucket, key)
    # Unknown source size -> always re-download; never trust a stale copy.
    if existing is not None and existing == expected:
        print(f"[SKIP] s3://{bucket}/{key} ({existing} bytes)")
        return
    with requests.get(url, stream=True, timeout=TIMEOUT_SECONDS) as response:
        response.raise_for_status()
        response.raw.decode_content = True  # store decoded bytes, not gzip
        s3.upload_fileobj(response.raw, bucket, key)
    actual = s3_size(bucket, key)
    if expected is not None and actual != expected:
        s3.delete_object(Bucket=bucket, Key=key)
        raise OSError(f"Truncated upload {key}: {actual} of {expected} bytes")
    print(f"[OK] {url} -> s3://{bucket}/{key} ({actual} bytes)")


def footer_num_rows(bucket: str, key: str) -> int:
    """Row count from the parquet footer (range read, no full download)."""
    fs = pyarrow.fs.S3FileSystem(region=s3.meta.region_name)
    with fs.open_input_file(f"{bucket}/{key}") as f:
        return pq.ParquetFile(f).metadata.num_rows


def ingest_trip_file(bucket: str, taxi_type: str, year_month: str) -> dict:
    url = tlc_url(taxi_type, year_month)
    key = bronze_prefix(taxi_type, year_month) + tlc_file_name(taxi_type, year_month)
    upload(url, bucket, key)
    return {"taxi_type": taxi_type, "source_url": url, "key": key,
            "bytes": s3_size(bucket, key), "num_rows": footer_num_rows(bucket, key)}


def main() -> None:
    args = parse_args(["BUCKET", "YEAR_MONTH", "TAXI_TYPES"])
    bucket, year_month = args["BUCKET"], args["YEAR_MONTH"]
    for taxi_type in parse_taxi_types(args["TAXI_TYPES"]):
        manifest = ingest_trip_file(bucket, taxi_type, year_month)
        write_json(bucket, manifest_key(year_month, taxi_type), manifest)
        print(f"[DONE] {year_month} {taxi_type}: {manifest['num_rows']} rows")


if __name__ == "__main__":
    main()
