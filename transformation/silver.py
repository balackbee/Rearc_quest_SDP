
from pyspark import pipelines as dp
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

spark = SparkSession.active()

CATALOG = spark.conf.get("catalog", "sdp_dev_catalog")
BRONZE = f"{CATALOG}.bronze"
SILVER = f"{CATALOG}.silver"

LINEAGE_COLUMNS = ["source_file", "source_file_modified"]


def clean_str(column_name: str) -> Column:
    trimmed = F.trim(F.col(column_name))
    return F.when(trimmed == "", F.lit(None)).otherwise(trimmed)


def trim_all_strings(df: DataFrame) -> DataFrame:
    return df.select(*[
        clean_str(f.name).alias(f.name) if isinstance(f.dataType, StringType) else F.col(f.name)
        for f in df.schema.fields
    ])


@dp.materialized_view(
    name=f"{SILVER}.silver_bls_observations",
    comment="BLS Productivity values, trimmed and typed. Q01-Q04 = quarters, Q05 = annual average (is_annual).",
)
@dp.expect_all_or_drop({
    "series_id_present": "series_id IS NOT NULL",
    "valid_year": "year BETWEEN 1900 AND 2100",
    "valid_period": "period RLIKE '^Q0[1-5]$'",
})
@dp.expect("value_is_numeric", "value IS NOT NULL")
def silver_bls_observations() -> DataFrame:
    df = trim_all_strings(spark.read.table(f"{BRONZE}.bronze_pr_data_current"))
    return (
        df.select(
            "series_id",
            F.col("year").cast("int").alias("year"),
            "period",
            F.col("value").cast("decimal(18,3)").alias("value"),
            "footnote_codes",
            (F.col("period") == "Q05").alias("is_annual"),
            F.when(F.col("period").rlike("^Q0[1-4]$"), F.substring("period", 3, 1).cast("int")).alias("quarter"),
            *LINEAGE_COLUMNS,
        )
        .dropDuplicates(["series_id", "year", "period", "value"])  # identical repeats only
    )


@dp.materialized_view(
    name=f"{SILVER}.silver_bls_series",
    comment="BLS Productivity series with readable label series_title; is_annual_only marks Q05-only series.",
)
@dp.expect_or_drop("series_id_present", "series_id IS NOT NULL")
@dp.expect("has_title", "series_title IS NOT NULL")
def silver_bls_series() -> DataFrame:
    df = trim_all_strings(spark.read.table(f"{BRONZE}.bronze_pr_series"))
    return df.select(
        "series_id",
        "series_title",
        "sector_code",
        "class_code",
        "measure_code",
        "duration_code",
        "seasonal",
        F.when(F.col("base_year") == "-", F.lit(None)).otherwise(F.col("base_year")).cast("int").alias("base_year"),
        "footnote_codes",
        F.col("begin_year").cast("int").alias("begin_year"),
        "begin_period",
        F.col("end_year").cast("int").alias("end_year"),
        "end_period",
        ((F.col("begin_period") == "Q05") & (F.col("end_period") == "Q05")).alias("is_annual_only"),
        *LINEAGE_COLUMNS,
    )


@dp.materialized_view(
    name=f"{SILVER}.silver_population",
    comment="US population by year from the DataUSA API (ACS 1-year estimates).",
)
@dp.expect_all_or_drop({
    "year_present": "year IS NOT NULL",
    "population_positive": "population > 0",
})
def silver_population() -> DataFrame:
    df = spark.read.table(f"{BRONZE}.bronze_population")
    return df.select(
        F.trim(F.col("nation_id").cast("string")).alias("nation_id"),
        F.trim(F.col("nation").cast("string")).alias("nation"),
        F.col("year").cast("int").alias("year"),
        F.col("population").cast("bigint").alias("population"),
        *LINEAGE_COLUMNS,
    )
