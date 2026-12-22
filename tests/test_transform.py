import pytest

from calgary311 import transform as t


def test_keeps_only_newest_version(raw):
    old = {"updated_date": "2026-01-02T00:00:00.000", "status_description": "Open"}
    rows = t.clean(raw({}, old)).collect()
    assert [r.status for r in rows] == ["Closed"]


def test_drops_rows_the_city_marked_for_deletion(raw):
    assert t.clean(raw({"status_description": "TO BE DELETED"})).count() == 0


@pytest.mark.parametrize("override, reason", [
    ({"service_request_id": None}, "missing id"),
    ({"requested_date": "not a date"}, "missing or invalid requested_date"),
    ({"closed_date": "2025-12-31T00:00:00.000"}, "closed before requested"),
])
def test_quarantines_invalid_rows(raw, override, reason):
    valid, bad = t.split_valid(t.clean(raw(override)))
    assert valid.count() == 0
    assert bad.first().reject_reason == reason


def test_coordinates_outside_calgary_become_null(raw):
    row = t.clean(raw({"latitude": "0", "longitude": "0"})).first()
    assert (row.latitude, row.longitude) == (None, None)


def test_fact_measures(raw):
    valid, _ = t.split_valid(t.clean(raw({"status_description": "Duplicate (Closed)"})))
    row = t.fact_service_request(valid).first()
    assert (row.days_to_close, row.is_duplicate, row.is_open) == (3, True, False)
    assert (row.requested_date_key, row.closed_date_key) == (20260101, 20260104)


def test_open_request_has_no_closing_values(raw):
    valid, _ = t.split_valid(t.clean(raw({"closed_date": None, "status_description": "Open"})))
    row = t.fact_service_request(valid).first()
    assert (row.days_to_close, row.closed_date_key, row.is_open) == (None, None, True)


def test_missing_community_maps_to_unknown_member(raw):
    valid, _ = t.split_valid(t.clean(raw({"comm_code": None, "comm_name": None})))
    row = t.dim_community(valid).first()
    assert (row.community_code, row.community_name) == ("UNK", "Unknown")


def test_date_dimension_has_no_gaps(raw):
    valid, _ = t.split_valid(t.clean(raw({})))
    assert t.dim_date(valid).count() == 4  # 1 to 4 January
