"""Local checks (no AWS, no Spark) for per-type mapping, missing columns, month bounds and DQ applicability."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src" / "lib"))

from taxi_types import (  # noqa: E402
    COLUMN_MAP,
    FLAG_RULES,
    REJECT_RULES,
    TAXI_TYPES,
    missing_columns,
    month_bounds,
    resolve_columns,
    rule_applies,
)


def test_yellow_airport_fee_matches_either_case():
    for name in ("Airport_fee", "airport_fee"):
        resolved = resolve_columns("yellow", ["tpep_pickup_datetime", "tpep_dropoff_datetime", name])
        assert resolved["airport_fee"] == name


def test_tips_and_tolls_share_one_column_across_types():
    for taxi_type in ("yellow", "green"):
        resolved = resolve_columns(taxi_type, ["tip_amount", "tolls_amount"])
        assert (resolved["tip_amount"], resolved["tolls"]) == ("tip_amount", "tolls_amount")
    resolved = resolve_columns("hvfhv", ["tips", "tolls"])
    assert (resolved["tip_amount"], resolved["tolls"]) == ("tips", "tolls")


def test_fhv_mixed_case_columns_resolve():
    file_columns = ["dispatching_base_num", "pickup_datetime", "dropOff_datetime", "PUlocationID", "DOlocationID",
                    "SR_Flag"]
    resolved = resolve_columns("fhv", file_columns)
    assert resolved["dropoff_datetime"] == "dropOff_datetime"
    assert resolved["pickup_location_id"] == "PUlocationID"
    assert resolved["trip_distance"] is None and resolved["fare_amount"] is None


def test_missing_columns_lists_every_mapped_column_absent_from_the_file():
    for taxi_type in TAXI_TYPES:
        assert {"pickup_datetime", "dropoff_datetime", "pickup_location_id"} <= COLUMN_MAP[taxi_type].keys()
    yellow = [c.upper() for c in COLUMN_MAP["yellow"].values()]  # names match case-insensitively
    assert missing_columns("yellow", yellow) == []
    assert missing_columns("yellow", [c for c in yellow if c != "PULOCATIONID"]) == ["pickup_location_id"]
    assert missing_columns("fhv", list(COLUMN_MAP["fhv"].values())) == ["is_shared"]  # SR_Flag


def test_month_bounds_cross_the_year_end():
    assert month_bounds("2024-12")[1].isoformat() == "2025-01-01T00:00:00"


def test_dq_rules_apply_only_where_columns_exist():
    expected_not_applicable = {
        "yellow": set(),
        "green": set(),
        "fhv": {"negative_amount", "negative_distance", "passenger_count_invalid"},
        "hvfhv": {"passenger_count_invalid"},
    }
    for taxi_type, not_applicable in expected_not_applicable.items():
        actual = {r for r in REJECT_RULES + FLAG_RULES if not rule_applies(r, taxi_type)}
        assert actual == not_applicable, taxi_type
