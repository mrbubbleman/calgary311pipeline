import json

import pytest

from calgary311 import quality
from calgary311 import transform as t
from calgary311.pipeline import run
from tests.conftest import BASE


def write(path, rows):
    path.write_text("\n".join(json.dumps(r) for r in rows))


def test_rerun_is_idempotent(spark, tmp_path):
    rows = [{**BASE, "service_request_id": f"26-{i}"} for i in range(5)]
    write(tmp_path / "a.jsonl", rows)
    run(spark, str(tmp_path), "e2e")
    first = sorted(spark.table("e2e.fact_service_request").collect())
    write(tmp_path / "b.jsonl", rows)  # the same records land again the next day
    run(spark, str(tmp_path), "e2e")
    assert sorted(spark.table("e2e.fact_service_request").collect()) == first
    assert len(first) == 5


def test_bad_batch_is_not_published(spark, tmp_path):
    write(tmp_path / "a.jsonl", [{**BASE, "requested_date": "garbage"}])
    with pytest.raises(quality.QualityError, match="quarantine rate"):
        run(spark, str(tmp_path), "badbatch")
    assert not spark.catalog.tableExists("badbatch.fact_service_request")


def test_checks_catch_orphans_and_duplicates(raw):
    valid, bad = t.split_valid(t.clean(raw({})))
    star = t.build_star(valid)
    star["dim_service"] = star["dim_service"].limit(0)
    star["dim_channel"] = star["dim_channel"].union(star["dim_channel"])
    failed = {c.name for c in quality.run_checks(star, valid, bad) if not c.passed}
    assert failed == {"service_key exists in dim_service", "dim_channel.channel_key is unique"}
