import pytest

from calgary311.pipeline import get_spark
from calgary311.transform import RAW_SCHEMA

BASE = {
    "service_request_id": "26-1", "requested_date": "2026-01-01T00:00:00.000",
    "updated_date": "2026-01-04T00:00:00.000", "closed_date": "2026-01-04T00:00:00.000",
    "status_description": "Closed", "source": "App", "service_name": "Roads - Potholes",
    "agency_responsible": "Roads", "comm_code": "BLN", "comm_name": "BELTLINE",
    "longitude": "-114.07", "latitude": "51.04", "_ingested_at": "2026-01-05T00:00:00+00:00",
}  # fmt: skip


@pytest.fixture(scope="session")
def spark():
    session = get_spark(local=True)
    yield session
    session.stop()


@pytest.fixture
def raw(spark):
    """raw({...}, {...}) builds raw rows; each dict overrides a valid default record."""
    def build(*overrides):
        rows = [{**BASE, **o} for o in overrides]
        return spark.createDataFrame([[r[c] for c in RAW_SCHEMA.names] for r in rows], RAW_SCHEMA)
    return build
