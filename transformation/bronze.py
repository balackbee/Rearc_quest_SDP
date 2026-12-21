
import re

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.active()

CATALOG = spark.conf.get("catalog", "sdp_dev_catalog")
BRONZE = f"{CATALOG}.bronze"
LANDING_PATH = spark.conf.get("landing_path", f"/Volumes/{CATALOG}/bronze/landing_area")

LINEAGE_COLUMNS = ["source_file", "source_file_modified", "loaded_at"]


def normalize_column_name(name: str) -> str:
    """'series_id        ' -> 'series_id', 'Nation ID' -> 'nation_id'. Names only, never values."""
    return re.sub(r"[^0-9a-zA-Z]+", "_", name.strip()).strip("_").lower()


def with_lineage(df: DataFrame) -> DataFrame:
    """Add file lineage. Must be applied directly to the file read, before renaming."""
    return df.select(
        "*",
        F.col("_metadata.file_path").alias("source_file"),
        F.col("_metadata.file_modification_time").alias("source_file_modified"),
        F.current_timestamp().alias("loaded_at"),
    )


def read_bls_tsv(file_name: str) -> DataFrame:
    """Read one BLS tab-separated file using its own header row; every value stays STRING."""
    raw = (
        spark.read.format("csv")
        .option("sep", "\t")
        .option("header", "true")        # column names from the file's first line
        .option("inferSchema", "false")  # values stay exactly as delivered (strings)
        .load(f"{LANDING_PATH}/{file_name}")
    )
    data_columns = raw.columns  # e.g. ['series_id        ', 'year', 'period', '       value', ...]
    return with_lineage(raw).select(
        *[F.col(f"`{c}`").alias(normalize_column_name(c)) for c in data_columns],
        *LINEAGE_COLUMNS,
    )


@dp.materialized_view(
    name=f"{BRONZE}.bronze_pr_data_current",
    comment="BLS Productivity values from pr.data.0.Current. Column names from the file header; values unchanged (STRING, untrimmed).",
)
def bronze_pr_data_current() -> DataFrame:
    return read_bls_tsv("pr.data.0.Current")


@dp.materialized_view(
    name=f"{BRONZE}.bronze_pr_series",
    comment="BLS Productivity series list from pr.series. Column names from the file header; values unchanged (STRING, untrimmed).",
)
def bronze_pr_series() -> DataFrame:
    return read_bls_tsv("pr.series")


@dp.materialized_view(
    name=f"{BRONZE}.bronze_population",
    comment="DataUSA population API: one row per element of the response's data array; values as sent by the API.",
)
def bronze_population() -> DataFrame:
    raw = spark.read.option("multiLine", "true").json(f"{LANDING_PATH}/population.json")
    rows = with_lineage(raw).select(F.explode("data").alias("record"), *LINEAGE_COLUMNS)
    record_fields = [field.name for field in rows.schema["record"].dataType.fields]
    return rows.select(
        *[F.col("record").getField(n).alias(normalize_column_name(n)) for n in record_fields],
        *LINEAGE_COLUMNS,
    )
