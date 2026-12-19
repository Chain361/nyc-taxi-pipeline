"""Month placeholders in sql/ (no AWS)."""
import re

import pytest

from export_samples import EXPORTS, SQL_DIR, load_sql, month

NO_MONTH_RANGE = {"q_silver_sample.sql", "q_iceberg_snapshots.sql"}


@pytest.mark.parametrize("source", sorted({p.name for p in SQL_DIR.glob("q_*.sql")} | set(EXPORTS.values())))
def test_queries_use_the_given_month_range(source):
    sql = load_sql(source, "my-bucket", "2019-03", "2023-11")
    assert not re.search(r"<[A-Z]+>|2024-", sql)
    assert ("BETWEEN '2019-03' AND '2023-11'" in sql) == (source not in NO_MONTH_RANGE)


def test_month_is_validated_before_it_goes_into_sql():
    assert month("2024-5") == "2024-05"
    for bad in ("", "latest", "2024", "2024-13", "2024-01-01", "2024-01' OR '1'='1"):
        with pytest.raises(ValueError):
            month(bad)
