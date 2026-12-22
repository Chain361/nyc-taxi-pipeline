import pytest

pytest.importorskip("pyspark")

import zones  # noqa: E402

HEADER = b'"LocationID","Borough","Zone","service_zone"\r\n'


def test_lookup_rows_are_read_with_quotes_and_bom():
    body = b"\xef\xbb\xbf" + HEADER + b'1,"EWR","Newark, Airport","EWR"\r\n'
    assert zones.parse(body) == [(1, "EWR", "Newark, Airport", "EWR")]


@pytest.mark.parametrize("body", [b"<html>maintenance</html>", HEADER], ids=["not_the_csv", "no_rows"])
def test_unusable_lookup_is_an_error_so_the_old_rows_stay(body):
    with pytest.raises(ValueError):
        zones.parse(body)
