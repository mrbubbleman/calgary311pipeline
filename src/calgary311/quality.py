"""Quality gate: checks that must pass before the star schema is published."""

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

MAX_QUARANTINE_RATE = 0.02
FOREIGN_KEYS = [  # fact column, dimension, dimension key
    ("requested_date_key", "dim_date", "date_key"),
    ("closed_date_key", "dim_date", "date_key"),
    ("service_key", "dim_service", "service_key"),
    ("community_key", "dim_community", "community_key"),
    ("channel_key", "dim_channel", "channel_key"),
]


class QualityError(Exception):
    pass


@dataclass
class Check:
    name: str
    passed: bool
    detail: str


def _duplicates(df: DataFrame, key: str) -> int:
    return df.groupBy(key).count().where("count > 1").count()


def run_checks(star: dict[str, DataFrame], valid: DataFrame, quarantined: DataFrame) -> list[Check]:
    fact = star["fact_service_request"]
    n_fact, n_valid, n_bad = fact.count(), valid.count(), quarantined.count()
    rate = n_bad / max(n_valid + n_bad, 1)

    checks = [
        Check("fact is not empty", n_fact > 0, f"{n_fact:,} rows"),
        Check("fact row count matches source", n_fact == n_valid, f"{n_fact:,} vs {n_valid:,}"),
        Check("quarantine rate within limit", rate <= MAX_QUARANTINE_RATE, f"{rate:.2%}"),
    ]
    unique_keys = [("fact_service_request", "service_request_id")]
    unique_keys += sorted({(dim, key) for _, dim, key in FOREIGN_KEYS})
    for table, key in unique_keys:
        n = _duplicates(star[table], key)
        checks.append(Check(f"{table}.{key} is unique", n == 0, f"{n:,} duplicated"))
    for column, dim, key in FOREIGN_KEYS:
        keys = star[dim].select(F.col(key).alias(column))
        n = fact.where(F.col(column).isNotNull()).join(keys, column, "left_anti").count()
        checks.append(Check(f"{column} exists in {dim}", n == 0, f"{n:,} orphans"))
    return checks


def enforce(checks: list[Check]) -> None:
    for c in checks:
        print(f"[{'PASS' if c.passed else 'FAIL'}] {c.name}: {c.detail}")
    failed = [c.name for c in checks if not c.passed]
    if failed:
        raise QualityError(f"Not publishing. Failed: {', '.join(failed)}")
