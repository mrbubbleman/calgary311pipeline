"""Transform: raw JSON -> clean service requests -> star schema. Pure functions, no I/O."""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from calgary311.ingest import FIELDS

# Read everything as text. The API omits null fields, so inferring a schema would be unstable.
RAW_SCHEMA = StructType([StructField(c, StringType()) for c in [*FIELDS, "_ingested_at"]])
UNKNOWN = "Unknown"


def _text(name: str) -> Column:
    """Trim, and turn empty strings into nulls."""
    trimmed = F.trim(F.col(name))
    return F.when(trimmed != "", trimmed)


def _key(*names: str) -> Column:
    """Surrogate key hashed from the natural key, so reruns always produce the same value."""
    return F.xxhash64(*[F.col(n) for n in names])


def clean(raw: DataFrame) -> DataFrame:
    """Type the columns, keep the newest version of each request, and label invalid rows."""
    typed = raw.select(
        _text("service_request_id").alias("service_request_id"),
        # try_ versions return null on bad input; plain casts fail the whole job on Databricks.
        *[F.expr(f"try_cast({c} AS timestamp)").alias(c)
          for c in ("requested_date", "updated_date", "closed_date", "_ingested_at")],
        F.coalesce(_text("status_description"), F.lit(UNKNOWN)).alias("status"),
        F.coalesce(_text("source"), F.lit(UNKNOWN)).alias("channel"),
        F.coalesce(_text("service_name"), F.lit(UNKNOWN)).alias("service_name"),
        F.coalesce(_text("agency_responsible"), F.lit(UNKNOWN)).alias("agency"),
        F.coalesce(F.upper(_text("comm_code")), F.lit("UNK")).alias("community_code"),
        F.coalesce(F.initcap(_text("comm_name")), F.lit(UNKNOWN)).alias("community_name"),
        F.expr("try_cast(longitude AS double)").alias("longitude"),
        F.expr("try_cast(latitude AS double)").alias("latitude"),
    )

    newest = Window.partitionBy("service_request_id").orderBy(
        F.col("updated_date").desc_nulls_last(), F.col("_ingested_at").desc_nulls_last()
    )
    latest = (
        typed.withColumn("_rank", F.row_number().over(newest))
        # Rows without an ID can't be deduplicated, so keep them all for quarantine.
        .where((F.col("_rank") == 1) | F.col("service_request_id").isNull())
        .where(F.col("status") != "TO BE DELETED")
        .drop("_rank")
    )

    in_calgary = F.col("latitude").between(50.8, 51.3) & F.col("longitude").between(-114.4, -113.8)
    return latest.withColumns({
        "latitude": F.when(in_calgary, F.col("latitude")),
        "longitude": F.when(in_calgary, F.col("longitude")),
        "reject_reason": F.when(F.col("service_request_id").isNull(), "missing id")
        .when(F.col("requested_date").isNull(), "missing or invalid requested_date")
        .when(F.col("closed_date") < F.col("requested_date"), "closed before requested"),
    })


def split_valid(cleaned: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return (valid, quarantined) rows."""
    valid = cleaned.where(F.col("reject_reason").isNull()).drop("reject_reason")
    return valid, cleaned.where(F.col("reject_reason").isNotNull())


def dim_service(valid: DataFrame) -> DataFrame:
    names = ("service_name", "agency")
    return valid.select(*names).distinct().select(_key(*names).alias("service_key"), *names)


def dim_channel(valid: DataFrame) -> DataFrame:
    channels = valid.select("channel").distinct()
    return channels.select(_key("channel").alias("channel_key"), "channel")


def dim_community(valid: DataFrame) -> DataFrame:
    """One row per code. If a name was ever changed, max() picks one so the key stays unique."""
    return (
        valid.groupBy("community_code")
        .agg(F.max("community_name").alias("community_name"))
        .select(_key("community_code").alias("community_key"), "community_code", "community_name")
    )


def dim_date(valid: DataFrame) -> DataFrame:
    """Every calendar day from the first request to the last request or closure."""
    bounds = valid.agg(
        F.to_date(F.min("requested_date")).alias("first"),
        F.to_date(F.greatest(F.max("requested_date"), F.max("closed_date"))).alias("last"),
    )
    days = bounds.select(F.explode(F.sequence("first", "last")).alias("date"))
    return days.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "EEEE").alias("day_name"),
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
    )


def fact_service_request(valid: DataFrame) -> DataFrame:
    """Grain: one row per service request, showing its latest known state."""
    return valid.select(
        "service_request_id",
        F.date_format("requested_date", "yyyyMMdd").cast("int").alias("requested_date_key"),
        F.date_format("closed_date", "yyyyMMdd").cast("int").alias("closed_date_key"),
        _key("service_name", "agency").alias("service_key"),
        _key("community_code").alias("community_key"),
        _key("channel").alias("channel_key"),
        "status",
        F.col("status").startswith("Duplicate").alias("is_duplicate"),
        F.col("status").contains("Open").alias("is_open"),
        F.datediff("closed_date", "requested_date").alias("days_to_close"),
        "latitude",
        "longitude",
    )


def build_star(valid: DataFrame) -> dict[str, DataFrame]:
    return {
        "dim_date": dim_date(valid),
        "dim_service": dim_service(valid),
        "dim_community": dim_community(valid),
        "dim_channel": dim_channel(valid),
        "fact_service_request": fact_service_request(valid),
    }
