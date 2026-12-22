"""Run the pipeline: raw files -> silver tables -> quality gate -> gold star schema."""

import argparse
import tempfile

from pyspark.sql import DataFrame, SparkSession

from calgary311 import quality, transform


def get_spark(local: bool) -> SparkSession:
    if not local:
        return SparkSession.builder.getOrCreate()  # Databricks provides the session
    return (
        SparkSession.builder.master("local[*]")
        .config("spark.sql.warehouse.dir", tempfile.mkdtemp(prefix="calgary311-"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")  # as strict as Databricks serverless
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def save(df: DataFrame, table: str) -> None:
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)


def run(spark: SparkSession, raw_path: str, schema: str) -> None:
    """Rebuild every table from the raw files, so a rerun always gives the same result."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    raw = spark.read.schema(transform.RAW_SCHEMA).json(raw_path)

    valid, quarantined = transform.split_valid(transform.clean(raw))
    save(valid, f"{schema}.silver_service_request")
    save(quarantined, f"{schema}.quarantine_service_request")
    valid = spark.table(f"{schema}.silver_service_request")
    quarantined = spark.table(f"{schema}.quarantine_service_request")

    star = transform.build_star(valid)
    quality.enforce(quality.run_checks(star, valid, quarantined))
    for name, df in star.items():  # reached only if every check passed
        save(df, f"{schema}.{name}")
        print(f"Published {schema}.{name}: {spark.table(f'{schema}.{name}').count():,} rows")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", required=True, help="folder of .jsonl.gz files")
    parser.add_argument("--schema", default="calgary311", help="target, e.g. workspace.calgary311")
    parser.add_argument("--local", action="store_true", help="run on this machine")
    parser.add_argument("--queries", help="SQL file to run and print afterwards (local only)")
    args = parser.parse_args()

    spark = get_spark(args.local)
    run(spark, args.raw, args.schema)
    if args.queries:
        spark.sql(f"USE {args.schema}")
        with open(args.queries, encoding="utf-8") as f:
            for query in filter(str.strip, f.read().split(";")):
                print(query.strip().splitlines()[0])
                spark.sql(query).show(10, truncate=False)


if __name__ == "__main__":
    main()
