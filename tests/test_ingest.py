import gzip
import json
from datetime import datetime, timezone

import pytest

from calgary311.ingest import fetch, land


class FakeSession:
    """Serves sorted IDs the way the API does: IDs after the last one, up to the limit."""

    def __init__(self, ids):
        self.ids, self.calls = ids, []

    def get(self, url, params, timeout):
        self.calls.append(params)
        last = params["$where"].split("service_request_id > '")[1].rstrip("'")
        page = [{"service_request_id": i} for i in self.ids if i > last][: params["$limit"]]
        return type("R", (), {"raise_for_status": lambda s: None, "json": lambda s: page})()


@pytest.mark.parametrize("n, calls", [(5, 3), (4, 3), (0, 1)])
def test_fetch_gets_every_record_once(n, calls):
    ids = [f"26-{i}" for i in range(n)]
    session = FakeSession(ids)
    got = [r["service_request_id"] for page in fetch(session, "2026-01-01", 2) for r in page]
    assert got == ids
    assert len(session.calls) == calls
    assert "updated_date >= '2026-01-01T00:00:00'" in session.calls[0]["$where"]


def test_land_stamps_records(tmp_path):
    now = datetime(2026, 1, 2, tzinfo=timezone.utc)
    path, count = land(iter([[{"service_request_id": "a"}], [{"service_request_id": "b"}]]),
                       tmp_path, now)
    rows = [json.loads(line) for line in gzip.open(path, "rt")]
    assert count == 2
    assert [r["service_request_id"] for r in rows] == ["a", "b"]
    assert rows[0]["_ingested_at"] == now.isoformat()


def test_failed_download_leaves_no_complete_file(tmp_path):
    def broken():
        yield [{"service_request_id": "a"}]
        raise ConnectionError

    with pytest.raises(ConnectionError):
        land(broken(), tmp_path, datetime(2026, 1, 2, tzinfo=timezone.utc))
    assert not list(tmp_path.glob("*.jsonl.gz"))
